(ns datahike.kabel.credentials
  "Kabel lifecycle credential transport for a JWT-authenticated WSS connection."
  (:require [clojure.core.async :as async :refer [go-loop <! >!]]
            [clojure.string :as str]
            [datahike.credentials :as credentials]
            [kabel.auth.websocket :as auth]
            [kabel.transport :as transport]))

(defn- lifecycle-operation [{:keys [type fn-name]}]
  (when (#{:kabel.remote/invoke :is.simm.distributed-scope/invoke} type)
    (case (str fn-name)
      "datahike.kabel/create-database-credentials" :create-database
      "datahike.kabel/delete-database-credentials" :delete-database
      nil)))

(defn- auth-valid? [principal]
  (let [{:keys [sub exp]} principal
        now #?(:clj (System/currentTimeMillis) :cljs (.now js/Date))]
    (and (map? principal)
         (some? sub)
         (or (nil? exp)
             (and (number? exp) (> exp (/ now 1000)))))))

(defn- tls-address? [url]
  (and (string? url) (str/starts-with? (str/lower-case url) "wss://")))

(defn- outgoing-middleware [[_ _ [in out] :as connection]]
  (let [[S peer] connection
        context (transport/connection-context connection)
        tls? (tls-address? (::transport/dial-address (some-> context deref)))
        principal (atom nil)
        decoded-in (async/chan 1000)
        encoded-out (async/chan 1000)]
    (when context
      (transport/update! context {::client-principal principal ::client-tls? tls?}))
    (go-loop []
      (if-let [msg (<! in)]
        (do
          (case (:type msg)
            :kabel/auth-ok (reset! principal (:principal msg))
            :kabel/auth-error (reset! principal nil)
            nil)
          (when (>! decoded-in msg) (recur)))
        (async/close! decoded-in)))
    (go-loop []
      (if-let [msg (<! encoded-out)]
        (do
          (if-let [op (lifecycle-operation msg)]
            (let [encoded (try
                            (update-in msg [:arg-map :config] credentials/encode-config
                                       {:operation op
                                        :encrypted? tls?
                                        :authenticated? (boolean (auth-valid? @principal))})
                            (catch #?(:clj Exception :cljs :default) e e))]
              (if (instance? #?(:clj Exception :cljs js/Error) encoded)
                (>! decoded-in {:type :kabel.remote/result
                                :request-id (:request-id msg)
                                :error {:type (:type (ex-data encoded))
                                        :message (ex-message encoded)}})
                (>! out encoded)))
            (>! out msg))
          (recur))
        (async/close! out)))
    [S peer [decoded-in encoded-out]]))

(defn client-middleware
  "Use in place of Kabel's client authentication middleware for lifecycle
   requests with store credentials. Compose it inside remote/middleware.
   Authentication options are the same as kabel.auth.websocket's
   authenticate-middleware. Credentials are encoded on the actual selected
   WSS connection, after its authentication handshake."
  [authenticate-options]
  (let [authenticate (auth/authenticate-middleware authenticate-options)]
    (fn [connection]
      (->> connection
           (transport/apply-middleware outgoing-middleware)
           (transport/apply-middleware authenticate)))))

(defn require-client-transport! [peer config]
  (when (and (credentials/protected-config? config)
             (not (some (fn [context]
                          (let [{::keys [client-tls? client-principal]} @context]
                            (and client-tls? (auth-valid? (some-> client-principal deref)))))
                        (vals (when peer (transport/connections peer))))))
    (throw (ex-info "Configure authenticated WSS with datahike.kabel.credentials/client-middleware."
                    {:type ::credentials/transport-refused}))))

(def ^:private verified (fn []))

(defn server-middleware
  "Install after authentication and before remote dispatch on a TLS-only
   listener. Its marker comes from the authenticated socket, never the wire."
  [connection]
  (let [[S peer [in out]] connection
        stamped-in (async/chan 1000)]
    (go-loop []
      (if-let [msg (<! in)]
        (let [msg (if (and (lifecycle-operation msg) (auth-valid? (:kabel/principal msg)))
                    (assoc-in msg [:arg-map ::verified] verified)
                    msg)]
          (when (>! stamped-in msg) (recur)))
        (async/close! stamped-in)))
    [S peer [stamped-in out]]))

(defn accept-config [request operation allow-ref]
  (let [secure? (identical? verified (::verified request))]
    (credentials/accept-config (dissoc (:config request) :writer :remote-peer)
                               {:operation operation :authenticated? secure? :encrypted? secure?}
                               allow-ref)))
