(ns kabel-server
  "JVM side of the Kabel writer check: serves a file-store database over a
  Kabel peer until the Jolt client is done, then checks that the client's
  transaction landed in its store. Run on the JVM only."
  (:require [datahike.api :as d]
            [datahike.kabel.cbor-handlers :as cb]
            [datahike.kabel.handlers :as handlers]
            [kabel.http-kit :as http-kit]
            [kabel.peer :as peer]
            [kabel.remote :as remote]
            [konserve-sync.core :as sync]
            [superv.async :refer [S <??]])
  (:import [java.io File]
           [java.net InetAddress ServerSocket]))

(def server-id #uuid "10000000-0000-0000-0000-000000000001")
(def store-id #uuid "20000000-0000-0000-0000-000000000001")

(defn- free-port []
  (with-open [s (ServerSocket. 0 0 (InetAddress/getByName "127.0.0.1"))] (.getLocalPort s)))

(defn -main [dir]
  (let [url (str "ws://127.0.0.1:" (free-port))
        cfg {:store {:id store-id :backend :file :path (str dir "/server-store")
                     :config {:encoding {:serializer :BoringSerializer}}}
             :schema-flexibility :read :keep-history? false}]
    (d/create-database cfg)
    (let [conn (d/connect cfg)
          handler (http-kit/create-http-kit-handler! S url server-id (atom {}) (atom {})
                                                     {:server-opts {:ip "127.0.0.1"}})
          p (peer/server-peer S handler server-id (comp (sync/server-middleware) remote/middleware)
                              cb/datahike-cbor-middleware)]
      (try
        (<?? S (peer/start p))
        (remote/serve p)
        (handlers/register-global-handlers! p)
        (handlers/register-store-for-remote-access! store-id conn p)
        (spit (str dir "/url") url)
        (println "Serving" url)
        (loop [i 0]
          (cond
            (.exists (File. (str dir "/done")))
            (let [commit (slurp (str dir "/commit"))]
              (assert (= commit (str (d/commit-id @conn))) "the server holds the client's commit")
              (assert (= #{["Ada"]} (d/q '[:find ?n :where [_ :person/name ?n]] @conn)))
              (println "Server holds commit" commit))

            (< i 3000) (do (Thread/sleep 200) (recur (inc i)))

            :else (throw (ex-info "The client did not finish" {:dir dir}))))
        (finally
          (<?? S (peer/stop p))
          (d/release conn)))))
  (shutdown-agents))
