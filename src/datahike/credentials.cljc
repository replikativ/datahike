(ns ^:no-doc datahike.credentials
  "Credential handling shared by the two database lifecycle transports."
  (:require [clojure.walk :as walk]
            [konserve.secret :as secret]
            [konserve.secret.cbor :as secret-cbor]
            [konserve.store :as ks]))

(defn wrap-config [config]
  (reduce (fn [cfg key]
            (cond-> cfg (map? (get cfg key)) (update key ks/wrap-credentials)))
          config
          [:store :writer :remote-peer]))

(defn protected-config? [config]
  (secret/contains-credential? (:store config)))

(defn- require-secure! [{:keys [operation authenticated? encrypted?]}]
  (when-not (and (#{:create-database :delete-database} operation) authenticated? encrypted?)
    (throw (ex-info "Store credentials require an authenticated, encrypted connection."
                    {:type ::transport-refused}))))

(defn encode-config
  "Keep the store identity visible for authorization. Encode access details only
   for the lifecycle request and only after checking the selected connection."
  [config connection]
  (let [config (wrap-config config)]
    (if (protected-config? config)
      (do
        (require-secure! connection)
        (-> config
            (assoc ::store (secret-cbor/encode-request (:store config) connection))
            (update :store select-keys [:id :backend])))
      config)))

(defn- resolve-refs [config allow-ref]
  (update config :store
          (fn [store]
            (walk/postwalk
             (fn [x]
               (if (secret/ref? x)
                 (let [approved (when-let [descriptor (secret/descriptor x)]
                                  (when allow-ref
                                    (try
                                      (allow-ref config descriptor)
                                      (catch #?(:clj Exception :cljs :default) _ nil))))]
                   (when-not (or (string? approved) (secret/credential? approved))
                     (throw (ex-info "This store credential reference is not allowed."
                                     {:type ::ref-refused})))
                   (if (string? approved) (secret/secret approved) approved))
                 x))
             store))))

(defn accept-config
  "Decode a lifecycle request. The allowlist is a server-supplied function of
   the requested config and descriptor, returning a trusted string or
   credential for an approved target and nil otherwise."
  [config connection allow-ref]
  (let [config (if (contains? config ::store)
                 (let [_ (require-secure! connection)
                       store (secret-cbor/decode-request (::store config) connection)]
                   (when-not (= (:store config) (select-keys store [:id :backend]))
                     (throw (ex-info "Store identity differs from the authorized identity."
                                     {:type ::store-mismatch})))
                   (-> config (dissoc ::store) (assoc :store store)))
                 config)
        config (wrap-config config)]
    (if (protected-config? config)
      (do (require-secure! connection)
          (resolve-refs config allow-ref))
      config)))

(defn store-error
  "Do not forward a legacy backend's exception from a credential-bearing
   operation. It may have received plain strings from konserve's shim."
  [config error]
  (if (protected-config? config)
    (let [type (:type (ex-data error))]
      (ex-info "A credential-bearing store operation failed."
               (cond-> {:store-id (get-in config [:store :id])}
                 (keyword? type) (assoc :type type))))
    error))
