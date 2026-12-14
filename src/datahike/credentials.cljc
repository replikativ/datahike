(ns ^:no-doc datahike.credentials
  "Credential handling shared by the two database lifecycle transports."
  (:require [clojure.walk :as walk]
            [konserve.protocols :as kp]
            [konserve.secret :as secret]
            [konserve.store :as ks]))

(defn wrap-config [config]
  (reduce (fn [cfg key]
            (cond-> cfg (map? (get cfg key)) (update key ks/wrap-credentials)))
          config
          [:store :writer :remote-peer]))

(defn- access-key?
  "Also recognize non-string credentials and legacy AES keys that Konserve
   leaves unwrapped."
  [store]
  (boolean
   (some (fn [x]
           (and (map? x)
                (or (some? (get-in x [:encryptor :key]))
                    (some #(and (contains? kp/credential-keys %) (some? (get x %))) (keys x)))))
         (tree-seq coll? seq store))))

(defn protected-config?
  "Whether `config`'s store carries access: a credential or an encryption key."
  [config]
  (or (secret/contains-credential? (:store config))
      (access-key? (:store config))))

(def ^:private location-keys
  "Credential keys whose values also say where the store is: a JDBC URL, a
   connection string, a URI with userinfo."
  [:jdbcUrl :jdbc-url :connection-uri :connection-string :uri])

(defn- strip-map
  "One map of a wrapped store config without its own access. Nested maps are
   left to the caller's walk."
  [m]
  (into {} (remove (fn [[_ v]] (secret/credential? v)))
        (cond-> (apply dissoc m kp/credential-keys)
          (map? (:encryptor m)) (update :encryptor dissoc :key)
          (or (secret/credential? (:uri m)) (secret/uri-userinfo? (:uri m))) (dissoc :uri))))

(defn without-access
  "`config` with its store access removed at any depth: konserve's credential
   keys (the one list of store credential keys), the encryption key, and any
   other wrapped credential. Identity and settings, such as `:id`,
   `:backend`, `:path` and the compressor, stay, so a catalog entry or reply
   still names where the database lives, unless only a credential says so
   (a JDBC URL, connection string or URI with userinfo)."
  [config]
  (cond-> config
    (map? (:store config))
    (update :store #(walk/postwalk (fn [x] (if (map? x) (strip-map x) x))
                                   (ks/wrap-credentials %)))))

(defn destination
  "Where a store config points, to compare two configs naming one store id:
   the config without its access and without konserve's `:config` settings
   (such as the compressor a new database adopts). A JDBC URL, connection
   string or URI with userinfo says where the store is and holds a secret
   too: it stays as its wrapped value, which compares by value and prints
   redacted. A destination from a catalog entry or reply lacks it."
  [store]
  (walk/postwalk (fn [x]
                   (if (map? x)
                     (dissoc (merge (strip-map x) (select-keys x location-keys)) :config)
                     x))
                 (ks/wrap-credentials store)))

(defn without-located-secrets
  "A destination without the parts only a credential says."
  [destination]
  (walk/postwalk (fn [x] (if (map? x) (into {} (remove (fn [[_ v]] (secret/credential? v))) x) x))
                 destination))

(defn managed-store [id]
  {:backend :datahike/managed :id id})

(defn managed? [store]
  (= :datahike/managed (:backend store)))

(defn- refuse! []
  (throw (ex-info "This database requires a registered server-side store."
                  {:type :datahike.http/store-refused})))

(defn- reject-legacy-access! [cfg]
  ;; A deprecated flat config can carry access outside :store.
  (when (or (contains? cfg ::store)
            (some #(some? (get cfg %)) kp/credential-keys)
            (secret/credential? (:uri cfg))
            (secret/uri-userinfo? (:uri cfg)))
    (refuse!)))

(defn remote-config
  "Only a store identity crosses the wire for protected or managed storage.
   The marker prevents fallback to a default backend when no resolver exists."
  [config]
  (if-not (map? config)
    config
    (let [cfg (dissoc config :writer :remote-peer)
          store (:store cfg)]
      (reject-legacy-access! cfg)
      (if (or (managed? store)
              (and (:id store) (= 1 (count store)))
              (protected-config? (wrap-config cfg)))
        (do (when-not (uuid? (:id store)) (refuse!))
            (assoc cfg :store (managed-store (:id store))))
        cfg))))

(defn incoming-config
  "Reject access supplied by the caller before consulting deployment code."
  [config]
  (let [cfg (wrap-config (dissoc config :writer :remote-peer))]
    (reject-legacy-access! cfg)
    (when (protected-config? cfg)
      (refuse!))
    cfg))

(defn- snapshot-locations
  "Resolve only references that name a destination. Keep the wrapped value
   with the connection so later lookups compare the actual locations, even
   when each lookup constructs a fresh function or a reference changes."
  [store]
  (walk/postwalk
   (fn [x]
     (if (map? x)
       (reduce (fn [m k]
                 (let [v (get m k)]
                   (if (secret/ref? v)
                     (assoc m k (secret/secret (secret/reveal v)))
                     m)))
               x location-keys)
       x))
   store))

(defn validate-resolver! [opts]
  (when-let [unsupported (some #(when (contains? opts %) %)
                               [:store-config-fn :create-store-config-fn])]
    (throw (ex-info (str unsupported " is unsupported here. Use :resolve-store with a function of the store UUID.")
                    {:type :datahike.http/invalid-config :option unsupported})))
  (when (and (some? (:resolve-store opts)) (not (fn? (:resolve-store opts))))
    (throw (ex-info ":resolve-store must be a function of the store UUID"
                    {:type :datahike.http/invalid-config}))))

(defn resolve-store
  "A configured resolver owns every store. Never merge client options into
   its result or fall back to a client location on a miss."
  [resolver store]
  (if resolver
    (let [id (:id store)
          resolved (when (uuid? id)
                     (try (resolver id)
                          (catch #?(:clj Exception :cljs :default) _ nil)))]
      (when-not (and (map? resolved) (keyword? (:backend resolved))
                     (not (managed? resolved)) (= id (get resolved :id id)))
        (refuse!))
      (try
        (snapshot-locations (ks/wrap-credentials (assoc resolved :id id)))
        (catch #?(:clj Exception :cljs :default) _ (refuse!))))
    (if (managed? store) (refuse!) store)))

(defn store-error
  "Do not forward a legacy backend's exception from a credential-bearing
   operation. It may have received plain strings from konserve's shim."
  [config error]
  (if (or (protected-config? (wrap-config config))
          (:datahike.http.system/store-access-required? config))
    (let [type (:type (ex-data error))]
      (ex-info "A credential-bearing store operation failed."
               (cond-> {:store-id (get-in config [:store :id])}
                 (keyword? type) (assoc :type type))))
    error))
