(ns datahike.test.no-history-test
  "`:db/noHistory` keeps no past values. A cardinality-one value written while
   its attribute still kept history has its assertion in the temporal index. When
   the attribute then turned `:db/noHistory` and the value was overwritten or
   retracted, no retraction was written and the assertion stayed: history held
   the old value as asserted and never retracted, so `d/history`, a history export
   and the index-build import took it for current.

   The other way round: a value written while the attribute was `:db/noHistory`
   has no assertion in the temporal index. When the flag was then switched off,
   history lacked a current value until it was overwritten, and after that held
   only its retraction."
  (:require [clojure.java.io :as io]
            [clojure.test :refer [deftest testing is]]
            [datahike.api :as d]
            [datahike.constants :as c]
            [datahike.migrate :as m]))

(defn- fresh []
  (let [cfg {:store {:backend :memory :id (random-uuid)}
             :keep-history? true :schema-flexibility :write}]
    (d/create-database cfg)
    (d/connect cfg)))

(defn- teardown [conn]
  (let [cfg (:config @conn)] (d/release conn) (d/delete-database cfg)))

(defn- secrets
  "[value added?] of every `:secret` datom in `db`."
  [db]
  (set (d/q '[:find ?v ?op :where [_ :secret ?v _ ?op]] db)))

(defn- setup! [conn card]
  (d/transact conn [{:db/ident :k :db/valueType :db.type/string
                     :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                    {:db/ident :secret :db/valueType :db.type/string :db/index true
                     :db/cardinality card}])
  (d/transact conn [{:k "a" :secret "s1"}])
  (d/transact conn [{:db/id [:db/ident :secret] :db/noHistory true}]))

(deftest an-overwritten-value-leaves-history
  (let [conn (fresh)]
    (try
      (setup! conn :db.cardinality/one)
      (d/transact conn [{:k "a" :secret "s2"}])
      (is (= #{["s2" true]} (secrets (d/history @conn))))
      (is (= #{["s2" true]} (secrets @conn)))
      (is (empty? (d/datoms (d/history @conn) :avet :secret "s1")))
      (finally (teardown conn)))))

(deftest a-retracted-value-leaves-history
  (doseq [card [:db.cardinality/one :db.cardinality/many]]
    (testing (str card)
      (let [conn (fresh)]
        (try
          (setup! conn card)
          (d/transact conn [[:db/retract [:k "a"] :secret "s1"]])
          (is (empty? (secrets (d/history @conn))))
          (is (empty? (secrets @conn)))
          (finally (teardown conn)))))))

(deftest a-current-value-stays-in-history-after-the-switch
  (testing "the switch takes the value's records out of the temporal indexes;
            the history view reads a :db/noHistory value from the current
            index, so history and as-of still show it"
    (let [conn (fresh)]
      (try
        (setup! conn :db.cardinality/one)
        (let [t (:tx (first (d/datoms @conn :aevt :secret)))]
          (is (= #{["s1" true]} (secrets (d/history @conn))))
          (is (= #{["s1" true]} (secrets (d/as-of @conn t)))))
        (finally (teardown conn))))))

(deftest the-switch-and-an-overwrite-in-one-transaction
  (let [written! (fn [conn]
                   (d/transact conn [{:db/ident :k :db/valueType :db.type/string
                                      :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                                     {:db/ident :secret :db/valueType :db.type/string
                                      :db/cardinality :db.cardinality/one}])
                   (d/transact conn [{:k "a" :secret "s1"}]))
        flag-on {:db/id [:db/ident :secret] :db/noHistory true}]
    (testing "switched on first: the overwrite falls under :db/noHistory"
      (let [conn (fresh)]
        (try
          (written! conn)
          (d/transact conn [flag-on {:k "a" :secret "s2"}])
          (is (= #{["s2" true]} (secrets (d/history @conn))))
          (finally (teardown conn)))))
    (testing "overwritten first: history still kept, so s1 keeps its records"
      (let [conn (fresh)]
        (try
          (written! conn)
          (d/transact conn [{:k "a" :secret "s2"} flag-on])
          (is (= #{["s1" true] ["s1" false] ["s2" true]} (secrets (d/history @conn))))
          (finally (teardown conn)))))))

(deftest an-earlier-period-of-the-current-value-stays
  (testing "only the current value's open assertion leaves; a period it had
            before, asserted and retracted, is history the flag keeps"
    (let [conn (fresh)]
      (try
        (d/transact conn [{:db/ident :k :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                          {:db/ident :secret :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one}])
        (d/transact conn [{:k "a" :secret "s1"}])
        (let [t1 (:tx (first (d/datoms @conn :aevt :secret)))]
          (d/transact conn [{:k "a" :secret "s2"}])
          (d/transact conn [{:k "a" :secret "s1"}])
          (d/transact conn [{:db/id [:db/ident :secret] :db/noHistory true}])
          (is (= #{["s1" true] ["s1" false] ["s2" true] ["s2" false]}
                 (secrets (d/history @conn))))
          (is (= #{["s1" true]} (secrets (d/as-of @conn t1)))))
        (finally (teardown conn))))))

(deftest an-imported-value-leaves-history-when-overwritten
  (testing "the dump writes the value before the flag, so the replay stores
            its assertion; the flag takes it out again, as in the source"
    (let [src (fresh)
          dst (fresh)
          dir (str (java.nio.file.Files/createTempDirectory
                    "dh-nohist" (make-array java.nio.file.attribute.FileAttribute 0))
                   "/dump")]
      (try
        (setup! src :db.cardinality/one)
        (m/export-db @src dir {:history? true})
        (is (true? (:verified? (m/import-db dst dir))))
        (d/transact dst [{:k "a" :secret "s2"}])
        (is (= #{["s2" true]} (secrets (d/history @dst))))
        (finally
          (teardown src) (teardown dst)
          (run! io/delete-file (reverse (file-seq (.getParentFile (io/file dir))))))))))

(deftest a-value-written-under-cardinality-one-leaves-after-widening
  (testing "a value written while the attribute was cardinality one has its
            assertion in history after the attribute became cardinality many"
    (let [conn (fresh)]
      (try
        (d/transact conn [{:db/ident :k :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                          {:db/ident :secret :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one}])
        (d/transact conn [{:k "a" :secret "s1"}])
        (d/transact conn [{:db/id [:db/ident :secret] :db/cardinality :db.cardinality/many}])
        (d/transact conn [{:db/id [:db/ident :secret] :db/noHistory true}])
        (d/transact conn [[:db/retract [:k "a"] :secret "s1"]])
        (is (empty? (secrets (d/history @conn))))
        (finally (teardown conn))))))

(deftest values-written-with-history-on-keep-their-history
  (testing "without :db/noHistory nothing changes: the superseded value stays
            in history with its retraction"
    (let [conn (fresh)]
      (try
        (d/transact conn [{:db/ident :k :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                          {:db/ident :secret :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one}])
        (d/transact conn [{:k "a" :secret "s1"}])
        (d/transact conn [{:k "a" :secret "s2"}])
        (is (= #{["s1" true] ["s1" false] ["s2" true]} (secrets (d/history @conn))))
        (finally (teardown conn))))))

(deftest an-import-drops-a-stale-assertion-the-dump-carries
  (testing "a dump from a database switched on before #1216 carries the old
            value's assertion without a retraction. The replay stores it, the
            flag takes it out again: the restore lacks a record the dump
            declares, so verification fails, and without it the history is
            repaired"
    (let [conn (fresh)
          t1 (inc c/tx0) t2 (+ 2 c/tx0) t3 (+ 3 c/tx0) t4 (+ 4 c/tx0)
          records [[t1 :db/txInstant #inst "2021-01-01" t1 true]
                   [100 :db/ident :k t1 true]
                   [100 :db/valueType :db.type/string t1 true]
                   [100 :db/cardinality :db.cardinality/one t1 true]
                   [100 :db/unique :db.unique/identity t1 true]
                   [101 :db/ident :secret t1 true]
                   [101 :db/valueType :db.type/string t1 true]
                   [101 :db/cardinality :db.cardinality/one t1 true]
                   [t2 :db/txInstant #inst "2021-01-02" t2 true]
                   [200 :k "a" t2 true]
                   [200 :secret "s1" t2 true]
                   [t3 :db/txInstant #inst "2021-01-03" t3 true]
                   [101 :db/noHistory true t3 true]
                   [t4 :db/txInstant #inst "2021-01-04" t4 true]
                   [200 :secret "s2" t4 true]]]
      (try
        (let [err (try (m/import-source conn (m/records->chunk-src records 100)
                                        {:source-meta {:history? true
                                                       :expected-count (count records)}})
                       nil
                       (catch clojure.lang.ExceptionInfo e e))]
          (is (= :import/verify-failed (:error (ex-data err))))
          (is (= 1 (:missing (:verification (ex-data err))))))
        (is (= #{["s2" true]} (secrets (d/history @conn))))
        (finally (teardown conn))))))

(deftest odd-values-are-cleaned-too
  (testing "a tuple (a vector) and false, values a search by value handles
            differently on some paths, are cleaned too: the cleanup reads the
            entity's history and matches the value, it does not search by it"
    (doseq [[type v1 v2] [[{:db/valueType :db.type/tuple
                            :db/tupleTypes [:db.type/long :db.type/long :db.type/long]}
                           [1 2 3] [4 5 6]]
                          [{:db/valueType :db.type/boolean} true false]]]
      (let [conn (fresh)]
        (try
          (d/transact conn [{:db/ident :k :db/valueType :db.type/string
                             :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                            (merge {:db/ident :secret :db/cardinality :db.cardinality/one} type)])
          (d/transact conn [{:k "a" :secret v1}])
          (d/transact conn [{:k "a" :secret v2}])
          (d/transact conn [{:db/id [:db/ident :secret] :db/noHistory true}])
          (d/transact conn [[:db/retract [:k "a"] :secret v2]])
          (is (not (contains? (secrets (d/history @conn)) [v2 true]))
              (str type ": the retracted value is gone from history"))
          (is (contains? (secrets (d/history @conn)) [v1 false])
              (str type ": the other value's history is untouched"))
          (finally (teardown conn)))))))

(defn- written-under-no-history! [conn]
  (d/transact conn [{:db/ident :k :db/valueType :db.type/string
                     :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                    {:db/ident :secret :db/valueType :db.type/string :db/index true
                     :db/cardinality :db.cardinality/one :db/noHistory true}])
  (d/transact conn [{:k "a" :secret "s1"}]))

(def ^:private flag-off {:db/id [:db/ident :secret] :db/noHistory false})

(deftest a-value-written-under-no-history-is-in-history-once-it-is-off
  (let [conn (fresh)]
    (try
      (written-under-no-history! conn)
      (d/transact conn [flag-off])
      (is (= #{["s1" true]} (secrets (d/history @conn))))
      (is (seq (d/datoms (d/history @conn) :avet :secret "s1")))
      (is (= (:tx (first (d/datoms @conn :aevt :secret)))
             (:tx (first (d/datoms (d/history @conn) :aevt :secret))))
          "the value keeps the transaction that wrote it")
      (testing "an overwrite then records the value's whole history"
        (d/transact conn [{:k "a" :secret "s2"}])
        (is (= #{["s1" true] ["s1" false] ["s2" true]} (secrets (d/history @conn))))
        (is (= #{["s2" true]} (secrets @conn))))
      (finally (teardown conn)))))

(deftest the-flag-and-an-overwrite-in-one-transaction
  (testing "switched off first: the value it finds current is kept, then overwritten"
    (let [conn (fresh)]
      (try
        (written-under-no-history! conn)
        (d/transact conn [flag-off {:k "a" :secret "s2"}])
        (is (= #{["s1" true] ["s1" false] ["s2" true]} (secrets (d/history @conn))))
        (finally (teardown conn)))))
  (testing "overwritten first: the overwrite still falls under :db/noHistory"
    (let [conn (fresh)]
      (try
        (written-under-no-history! conn)
        (d/transact conn [{:k "a" :secret "s2"} flag-off])
        (is (= #{["s2" true]} (secrets (d/history @conn))))
        (finally (teardown conn))))))

(deftest a-history-dump-restores-such-a-value
  (doseq [overwrite? [false true]]
    (testing (if overwrite? "overwritten after the flag went off" "still current")
      (let [src (fresh)
            dst (fresh)
            dir (str (java.nio.file.Files/createTempDirectory
                      "dh-no-history" (make-array java.nio.file.attribute.FileAttribute 0))
                     "/dump")]
        (try
          (written-under-no-history! src)
          (d/transact src [flag-off])
          (when overwrite? (d/transact src [{:k "a" :secret "s2"}]))
          (m/export-db @src dir {:history? true})
          (is (true? (:verified? (m/import-db dst dir))))
          (is (= (secrets @src) (secrets @dst)))
          (is (= (secrets (d/history @src)) (secrets (d/history @dst))))
          (finally
            (teardown src) (teardown dst)
            (run! io/delete-file (reverse (file-seq (.getParentFile (io/file dir)))))))))))

(deftest switching-it-on-and-off-again-repairs-an-older-database
  (testing "a database switched off before this fix lacks the value in history;
            switching the flag on and off again copies it"
    (let [conn (fresh)]
      (try
        (written-under-no-history! conn)
        (with-redefs [datahike.db.transaction/follow-history-setting (fn [db-after _ _] db-after)]
          (d/transact conn [flag-off]))
        (is (empty? (secrets (d/history @conn))) "as before this fix")
        (d/transact conn [{:db/id [:db/ident :secret] :db/noHistory true}])
        (d/transact conn [flag-off])
        (is (= #{["s1" true]} (secrets (d/history @conn))))
        (finally (teardown conn))))))

(deftest switching-it-off-and-on-again-cleans-an-older-database
  (doseq [card [:db.cardinality/one :db.cardinality/many]]
    (testing (str card ": a database switched on before the cleanup moved to the
              switch keeps the value's records; switching the flag off and on
              again removes them, and a later overwrite leaves history clean")
      (let [conn (fresh)]
        (try
          (with-redefs [datahike.db.transaction/drop-history-setting (fn [db-after _ _] db-after)]
            (setup! conn card))
          (d/transact conn [flag-off])
          (d/transact conn [{:db/id [:db/ident :secret] :db/noHistory true}])
          (d/transact conn [[:db/retract [:k "a"] :secret "s1"]])
          (is (empty? (secrets (d/history @conn))))
          (finally (teardown conn)))))))
