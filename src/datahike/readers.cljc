(ns datahike.readers
  (:require [datahike.connections :refer [lookup-connection *connections*]]
            [datahike.writing :as dw]
            [datahike.datom :refer [datom] :as dd]
            [datahike.time]
            #?(:cljs [datahike.db :refer [HistoricalDB AsOfDB SinceDB]])
            [datahike.impl.entity :as de]
            [datahike.core :refer [init-db] :as dc]
            [replikativ.logging :as log]
            [datahike.store-keys :as keys]
            [konserve.core :as k])
  #?(:clj
     (:import [datahike.datom Datom]
              [datahike.db HistoricalDB AsOfDB SinceDB])))

(def tempid dc/tempid)

(def datom-from-reader dd/datom-from-reader)

(defn db-from-reader [{:keys [schema datoms store-id commit-id] :as raw-db}]
  (if (and store-id commit-id)
    #?(:cljs (throw (ex-info "Reader not supported." {:type   :reader-not-supported
                                                      :raw-db raw-db}))
       :clj
       (if-let [conn (lookup-connection store-id)]
         ;; A commit id is a content address. When it is the connection's
         ;; head, hand back the db we already hold, as `deref-conn` does for an
         ;; unmoved head: rebuilding it would restore every secondary index on
         ;; each request.
         (let [db @conn]
           (if (= commit-id (get-in db [:meta :datahike/commit-id]))
             db
             (let [store (:store db)]
               (when-let [raw-db (k/get store (keys/commit commit-id) nil {:sync? true})]
                 (dw/stored->db-read-only raw-db store)))))
         (log/raise (ex-info "Could not find active connection. Did you connect already?"
                             {:type :no-connection-for-db
                              :raw-db raw-db}))))
    (init-db (map (fn [[e a v tx]] (datom e a v tx)) datoms) schema)))

(defn history-from-reader [{:keys [origin]}]
  (HistoricalDB. origin (volatile! nil)))

(defn since-from-reader [{:keys [origin time-point]}]
  (SinceDB. origin time-point (volatile! nil)))

(defn as-of-from-reader [{:keys [origin time-point]}]
  (AsOfDB. origin time-point (volatile! nil)))

(defn connection-from-reader [conn-id]
  (:conn (@*connections* conn-id)))

(defn entity-from-reader [{:keys [db eid]}]
  (de/entity db eid))

(def ^{:doc "Data readers for EDN readers. In CLJS they’re registered automatically. In CLJ, if `data_readers.clj` do not work, you can always do

             ```
             (clojure.edn/read-string {:readers data-readers} \"...\")
             ```"}
  edn-readers
  {'datahike/timestamp    datahike.time/parse-timestamp
   'datahike/date         datahike.time/parse-date
   'datahike/Datom        datahike.readers/datom-from-reader
   'datahike/DB           datahike.readers/db-from-reader
   'datahike/HistoricalDB datahike.readers/history-from-reader
   'datahike/SinceDB      datahike.readers/since-from-reader
   'datahike/AsOfDB       datahike.readers/as-of-from-reader
   'datahike/Connection   datahike.readers/connection-from-reader
   'db/id                 datahike.readers/tempid})

#?(:cljs
   (doseq [[tag cb] edn-readers] (cljs.reader/register-tag-parser! tag cb)))
