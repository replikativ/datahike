(ns datahike.test.migrate-schema-values-test
  "Export/import round trips of schema-level values:
   a long-valued schema attribute whose value equals a system entity id, entity
   specs, and a map-form attribute rename."
  (:require [clojure.test :refer [deftest testing is]]
            [datahike.api :as d]
            [datahike.constants :as c]
            [datahike.migrate :as m]
            [datahike.migrate.cbor :as mcbor])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

(defn- cfg []
  {:store {:backend :memory :id (java.util.UUID/randomUUID)}
   :keep-history? true :schema-flexibility :write})

(defn- fresh-conn [] (d/connect (doto (cfg) d/create-database)))

(defn- teardown [conn]
  (let [c (:config @conn)] (d/release conn) (d/delete-database c)))

(defn- dump-dir []
  (str (Files/createTempDirectory "dh-attr-refs-schema" (make-array FileAttribute 0)) "/dump"))

(defn- root-message [e]
  (loop [x e] (if-let [c (.getCause ^Throwable x)] (recur c) (ex-message x))))

(deftest schema-values-survive-export-import
  (let [src (fresh-conn)
        dst (fresh-conn)
        dir (dump-dir)]
    (try
      (d/transact src [{:db/ident :account/email :db/valueType :db.type/string
                        :db/unique :db.unique/identity :db/cardinality :db.cardinality/one
                        ;; 50 is the id of the system entity :dh.ref/temporal
                        :db/maxLength 50}
                       {:db/ident :account/nick :db/valueType :db.type/string
                        :db/cardinality :db.cardinality/one}
                       {:db/ident :account/balance :db/valueType :db.type/long
                        :db/cardinality :db.cardinality/one}])
      (d/transact src [{:db/ident :account/guard
                        :db.entity/attrs [:account/email :account/balance]}])
      (d/transact src [{:account/email "a@x" :account/balance 1 :account/nick "ann"
                        :db/ensure :account/guard}])
      (let [aid (:db/id (d/entity @src :account/nick))]
        (d/transact src [{:db/id aid :db/ident :account/handle}]))
      (m/export-db @src dir)
      (m/import-db dst dir)
      (testing ":db/maxLength keeps its number"
        (is (= 50 (:db/maxLength (get (:schema @dst) :account/email)))))
      (testing "the rename survives and the data follows it"
        (is (= #{["ann"]} (d/q '[:find ?v :where [_ :account/handle ?v]] @dst))))
      (testing "the entity spec survives and is enforced on the target"
        (is (= #{:account/email :account/balance}
               (set (:db.entity/attrs (d/pull @dst '[:db.entity/attrs] [:db/ident :account/guard])))))
        (d/transact dst [{:account/email "c@x" :account/balance 2 :db/ensure :account/guard}])
        (is (re-find #"missing attributes"
                     (try (d/transact dst [{:account/email "b@x" :db/ensure :account/guard}]) ""
                          (catch Exception e (root-message e))))))
      (finally (teardown src) (teardown dst)))))

(deftest a-source-without-numbering-has-only-entities-of-its-own
  (testing "a record source that declares no :system-idents may use any id, also
            one that is a system entity here"
    (let [records (fn [t]
                    [[t :db/txInstant #inst "2021-01-01" t true]
                     [200 :db/ident :p/name t true]
                     [200 :db/valueType (mcbor/->SysRef :db.type/string) t true]
                     [200 :db/cardinality :db.cardinality/one t true]
                     [201 :db/ident :p/friend t true]
                     [201 :db/valueType :db.type/ref t true]
                     [201 :db/cardinality :db.cardinality/one t true]
                     [202 :db/ident :p/pair t true]
                     [202 :db/valueType :db.type/tuple t true]
                     [202 :db/tupleTypes [:db.type/ref :db.type/long] t true]
                     [202 :db/cardinality :db.cardinality/one t true]
                     [22 :p/name "Ann" t true]
                     [57 :p/name "Bob" t true]
                     [57 :p/friend 22 t true]
                     [57 :p/pair [22 22] t true]
                     [58 :p/name "Cy" t true]
                     [58 :p/friend 58 t true]])
          run (fn [t eids]
                (let [records (records t)
                      dst (fresh-conn)
                      system (fn [] (into #{} (comp (filter #(contains? (:system-entities @dst) (:e %)))
                                                    (map (juxt :e :a :v)))
                                          (d/datoms @dst :eavt)))
                      before (system)]
                  (try
                    (let [errors (try (m/import-source dst (m/records->chunk-src records 10)
                                                       {:source-meta {:expected-count (count records)} :eids eids})
                                      nil
                                      (catch clojure.lang.ExceptionInfo e
                                        (set (map (comp :error ex-data) (take-while some? (iterate ex-cause e))))))
                          ann (d/q '[:find ?e . :where [?e :p/name "Ann"]] @dst)
                          cy (d/q '[:find ?e . :where [?e :p/name "Cy"]] @dst)]
                      (is (= before (system))
                          "no system entity gained or lost a datom")
                      (or errors
                          (= [cy #{[ann [ann 22]]}]
                             [(d/q '[:find ?f . :in $ ?e :where [?e :p/friend ?f]] @dst cy)
                              (d/q '[:find ?f ?p :where [?e :p/name "Bob"] [?e :p/friend ?f] [?e :p/pair ?p]] @dst)])))
                    (finally (d/release dst)))))]
      (doseq [t [536870913 (inc c/tx0)]]
        (is (= true (run t :allocate) (run t :offset))))
      (is (= true (run 536870913 :preserve))
          "an entity of 0.8 keeps its number in the user partition, where no system entity is")
      (is (contains? (run (inc c/tx0) :preserve) :import/system-entity-collision)
          "ids cannot be kept that belong to system entities here"))))

(deftest an-attribute-with-a-name-only-stays-among-the-attributes
  (testing "New ids for the entities of an open database: what it numbers as an
            attribute gets the id of one, without any declaration to tell."
    (let [cfg #(assoc (cfg) :schema-flexibility :read)
          conn (fn [] (d/connect (doto (cfg) d/create-database)))
          src (conn)
          dir (dump-dir)]
      (d/transact src [{:note "a" :tag "x"}])
      (d/transact src [{:db/ident :color/red} {:note "b"}])
      (m/export-db @src dir)
      (doseq [opts [{} {:batch-size 1} {:build-indexes? true}]
              :let [dst (conn)]]
        (testing (pr-str opts)
          (is (true? (:verified? (m/import-db dst dir (assoc opts :eids :allocate)))))
          (is (= #{2048 2049} (into #{} (map #(d/entid @dst %)) [:note :tag])))
          (is (< c/user0 (d/entid @dst :color/red)))
          (is (= #{["a"] ["b"]} (d/q '[:find ?v :where [_ :note ?v]] @dst)))
          (d/transact dst [{:new 1}])
          (is (= 2050 (d/entid @dst :new))))
        (teardown dst))
      (teardown src))))
