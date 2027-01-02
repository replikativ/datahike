(ns datahike.test.utils
  (:require
   [clojure.core.async :refer [<!]]
   [clojure.walk :as walk]
   [datahike.api :as d]
   [datahike.constants :as const]
   [datahike.db :as db]
   [datahike.db.utils :as dbu]
   [datahike.tools :as tools])
  #?(:clj (:import [java.util UUID Date])))

(defn with-legacy-ident-alias
  "Recreate the derived schema of a snapshot renamed before #972. Its
   :db/ident datom and reverse ident map already carry the current name."
  [database alias current]
  (let [schema (assoc (:schema database) alias (assoc (get (:schema database) current) :db/ident alias))]
    (-> database
        (assoc :schema schema :rschema (dbu/rschema schema))
        (assoc-in [:ident-ref-map alias] (get-in database [:ident-ref-map current]))
        db/new-snapshot)))

(defn short-ids
  "`data` with every entity id that a database allocated replaced by its `t`:
   the first transaction of a database has t 1, its first new entity t 2."
  [data]
  (walk/postwalk #(if (and (number? %) (< const/user0 % const/usermax))
                    (- % const/user0)
                    %)
                 data))

(defn eav
  "`[e a v]` of a datom of `db`, the attribute by its name."
  [db datom]
  [(:e datom) (d/ident db (:a datom)) (:v datom)])

(defn data
  "`[e a v]` of every datom about an entity that the user created: not those
   of system entities, attributes and transactions."
  [db]
  (into [] (comp (filter #(< const/user0 (:e %))) (map #(eav db %))) (d/datoms db :eavt)))

(defn get-all-datoms
  "Based on Wanderung function `wanderung.datahike/extract-datahike-data`."
  ([db] (get-all-datoms db identity))
  ([db final-xform]
   (let [txs (->> db
                  (d/q '[:find ?tx ?inst
                         :in $
                         :where
                         [?tx :db/txInstant ?inst]
                         [(< #inst "1970-01-02" ?inst)]])
                  (sort-by first))
         query {:query '[:find ?e ?a ?v ?t ?added
                         :in $ ?t
                         :where
                         [?e ?a ?v ?t ?added]
                         (not [?e :db/txInstant ?v ?t ?added])]
                :args [(d/history db)]}]
     (into []
           (comp (mapcat
                  (fn [[tid tinst]]
                    (->> (d/q (update-in query [:args] conj tid))
                         (sort-by first)
                         (into [[tid :db/txInstant tinst tid true]]))))
                 final-xform)
           txs))))

(defn unmap-tx-timestamp [[e a _ tx added :as datom]]
  (if (= a :db/txInstant)
    [e a :timestamp tx added]
    datom))

(defn cfg-template
  "Returning a config template with a random store-id"
  []
  {:store {:backend :memory
           :id #?(:clj (java.util.UUID/randomUUID) :cljs (random-uuid))}
   :keep-history? true
   :schema-flexibility :read})

(defn recreate-database [cfg]
  (d/delete-database cfg)
  (d/create-database cfg)
  cfg)

(defn setup-db-async
  "Channel-returning `setup-db` for `deftest-async` bodies: recreate + connect,
   AWAITING the async create/connect on cljs (plain `setup-db` connects before the
   create channel resolves → \"store does not exist\"). `(<! (setup-db-async cfg))`
   yields a connection on both platforms — on JVM the sync value is wrapped in a
   go-channel. Reusable across all connection-based suites being ported to cljs."
  [cfg]
  (clojure.core.async/go
    #?(:clj  (do (recreate-database cfg) (d/connect cfg))
       :cljs (do (<! (d/delete-database cfg))
                 (<! (d/create-database cfg))
                 (<! (d/connect cfg {:sync? false}))))))

(defn with-connect-fn [cfg body-fn]
  (let [conn (d/connect cfg)]
    (try
      (body-fn conn)
      (finally
        (d/release conn)))))

(defmacro with-connect [[conn cfg] & body]
  `(with-connect-fn ~cfg (fn [~conn] ~@body)))

(defn provide-unique-id [cfg]
  (assoc-in cfg [:store :id] #?(:clj (UUID/randomUUID)
                                :cljs (random-uuid))))

(defn setup-db
  "Setting up a test-db in memory by default.  Deep-merges the passed config into the defaults."
  ([]
   (setup-db {}))
  ([cfg]
   (setup-db cfg (not (get-in cfg [:store :id]))))
  ([cfg gen-uuid?]
   (let [cfg (cond-> (tools/deep-merge (cfg-template) cfg)
               gen-uuid? (provide-unique-id))]
     (recreate-database cfg)
     (d/connect cfg))))

(defn all-true? [c] (every? true? c))

(defn all-eq? [c1 c2] (all-true? (map = c1 c2)))

(defn setup-default-db [config test-data]
  (recreate-database config)
  (let [conn (d/connect config)]
    (try
      (d/transact conn test-data)
      conn
      (catch #?(:clj Throwable :cljs :default) e
        (try (d/release conn)
             (finally (d/delete-database config)))
        (throw e)))))

(defn teardown-db [conn]
  (let [config (:config @conn)]
    (try (d/release conn)
         (finally (d/delete-database config)))))

(defn with-db
  "Test database fixture"
  ([config f]
   (with-db config [] f))
  ([config test-data f]
   (let [conn (setup-default-db config test-data)]
     (try
       (f)
       (finally (teardown-db conn))))))

(defn sleep [ms]
  #?(:clj (Thread/sleep ms)
     :cljs (js/setTimeout (fn []) ms)))

(defn get-time []
  #?(:clj (.getTime (Date.))
     :cljs (.getTime (js/Date.))))

(defn conn-id []
  (str (get-time)))

(defn error-msg-satisfies? [pred err]
  (and err
       (pred
        #?(:clj  (ex-message err)
           :cljs (or (ex-message err) (.-message err))))))
