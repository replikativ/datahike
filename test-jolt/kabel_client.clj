(ns kabel-client
  "Jolt side of the Kabel writer check. `write` connects to the JVM server with
  `:writer {:backend :kabel}`, transacts and checks the report; `reconnect`
  starts from an empty replica and must sync to the same commit."
  (:require [clojure.core.async :as a]
            [datahike.api :as d]
            [datahike.kabel.cbor-handlers :as cb]
            [datahike.kabel.connector]
            [datahike.kabel.writer]
            [kabel.peer :as peer]
            [kabel.remote :as remote]
            [konserve-sync.core :as sync]
            [superv.async :refer [S]]))

(def server-id #uuid "10000000-0000-0000-0000-000000000001")
(def store-id #uuid "20000000-0000-0000-0000-000000000001")

(defn- await! [label ch]
  (let [[v port] (a/alts!! [ch (a/timeout 30000)])]
    (when-not (= port ch) (throw (ex-info "Timed out" {:operation label})))
    (when (instance? Throwable v) (throw v))
    v))

(defn -main [dir mode]
  (let [url (slurp (str dir "/url"))
        p (peer/client-peer S (random-uuid) (comp (sync/client-middleware) remote/middleware)
                            cb/datahike-cbor-middleware)
        service (remote/serve p)
        q '[:find ?n :where [_ :person/name ?n]]]
    (try
      (await! :connect (remote/connect S p url))
      (let [conn (await! :replica (d/connect {:store {:id store-id :backend :file :path (str dir "/" mode "-replica")
                                                      :config {:encoding {:serializer :BoringSerializer}}}
                                              :schema-flexibility :read :keep-history? false
                                              :writer {:backend :kabel :local-peer p :peer-id server-id}}
                                             {:sync? false}))]
        (try
          (case mode
            "write"
            (let [report (d/transact conn [{:person/name "Ada"}])
                  commit (d/commit-id (:db-after report))]
              (assert (uuid? commit))
              (assert (seq (:tx-data report)))
              (assert (empty? (d/q q (:db-before report))))
              (assert (= #{["Ada"]} (d/q q (:db-after report)) (d/q q @conn)))
              (spit (str dir "/commit") (str commit))
              (println "Transacted through the JVM writer:" commit))

            "reconnect"
            (do (assert (= #{["Ada"]} (d/q q @conn)))
                (assert (= (slurp (str dir "/commit")) (str (d/commit-id @conn))))
                (println "A fresh replica synced commit" (d/commit-id @conn))))
          (finally (d/release conn))))
      (finally
        (peer/disconnect! p)
        ((:stop! service))
        (await! :service-stop (:done service))
        (await! :peer-stop (peer/stop p))
        (shutdown-agents)))))
