(ns ^:no-doc datahike.credentials
  "Credential handling shared by the two database lifecycle transports."
  (:require [clojure.string :as str]
            [clojure.walk :as walk]
            [konserve.protocols :as kp]
            [konserve.secret :as secret]
            [konserve.secret.cbor :as secret-cbor]
            [konserve.store :as ks]))

(defn wrap-config [config]
  (reduce (fn [cfg key]
            (cond-> cfg (map? (get cfg key)) (update key ks/wrap-credentials)))
          config
          [:store :writer :remote-peer]))

(defn- encryptor-key?
  "Whether a store config holds an encryption key at any depth, wrapped or
   not: konserve wraps strings and 32-byte AES-GCM keys, but a legacy AES key
   of another type stays raw and is access all the same."
  [store]
  (boolean (some #(and (map? %) (map? (:encryptor %)) (some? (:key (:encryptor %))))
                 (tree-seq coll? seq store))))

(defn protected-config?
  "Whether `config`'s store carries access: a credential or an encryption key."
  [config]
  (or (secret/contains-credential? (:store config))
      (encryptor-key? (:store config))))

(def lifecycle-operations
  "The requests that may carry store credentials: creating and deleting a
   database, and connecting to (or checking) one whose access the server does
   not hold, for example after a restart."
  #{:create-database :delete-database :connect-database})

(def ^:private location-keys
  "Credential keys whose values also say where the store is: a JDBC URL, a
   connection string, a URI with userinfo."
  [:jdbcUrl :jdbc-url :connection-uri :connection-string :uri])

(defn- locator
  "Where a location-bearing credential string points, without its secrets:
   userinfo and any parameter whose name marks a secret are removed. nil if
   what remains could still hold one."
  [s]
  (let [l (-> s
              (str/replace #"(?i)^((?:[a-z][a-z0-9+.-]*:)+//)[^/?#]*@" "$1")
              (str/replace #"(?i)(^|[;?&])[^;?&=]*(password|pwd|key|signature|sig|secret|token|credential)[^;?&=]*=[^;&]*"
                           "$1"))]
    (when-not (or (str/blank? l) (str/includes? l "@")) l)))

(defn- literal-string [v]
  (cond (string? v) v
        (secret/secret? v) (secret/reveal v)))

(defn- strip-map
  "One map of a wrapped store config without its own access, its
   location-bearing credentials replaced by their locators. Nested maps are
   left to the caller's walk."
  [m]
  (let [locators (into {} (keep (fn [k] (when-let [l (some-> (get m k) literal-string locator)] [k l])))
                       location-keys)]
    (merge (into {} (remove (fn [[_ v]] (secret/credential? v)))
                 (cond-> (apply dissoc m kp/credential-keys)
                   (map? (:encryptor m)) (update :encryptor dissoc :key)
                   (or (secret/credential? (:uri m)) (secret/uri-userinfo? (:uri m))) (dissoc :uri)))
           locators)))

(defn without-access
  "`config` with its store access removed at any depth: konserve's credential
   keys (the one list of store credential keys), the encryption key, and any
   other wrapped credential. Identity and settings, such as `:id`,
   `:backend`, `:path` and the compressor, stay, and so does where a JDBC
   URL, connection string or URI points, without its userinfo and secret
   parameters. A catalog entry or reply still names where the database lives."
  [config]
  (cond-> config
    (map? (:store config))
    (update :store #(walk/postwalk (fn [x] (if (map? x) (strip-map x) x))
                                   (ks/wrap-credentials %)))))

(defn access
  "The access part of a wrapped store config: the paths to its credentials
   and encryption keys."
  [store]
  (reduce-kv (fn [m k v]
               (cond
                 (secret/credential? v) (assoc m k v)
                 (and (= :encryptor k) (map? v) (some? (:key v)))
                 (assoc m k (assoc (access v) :key (:key v)))
                 (map? v) (let [sub (access v)] (cond-> m (seq sub) (assoc k sub)))
                 :else m))
             {} store))

(defn- deep-merge [a b]
  (merge-with (fn [x y] (if (and (map? x) (map? y)) (deep-merge x y) y)) a b))

(defn with-access
  "`config` with the access in `access-config`'s store put back into its own
   store, and nothing else of that store: identity and settings stay as
   `config` has them."
  [config access-config]
  (let [kept (access (:store (wrap-config access-config)))]
    (cond-> config
      (and (map? (:store config)) (seq kept)) (update :store deep-merge kept))))

(defn- require-secure! [{:keys [operation authenticated? encrypted?]}]
  (when-not (and (lifecycle-operations operation) authenticated? encrypted?)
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
  (if (or (protected-config? (wrap-config config))
          (:datahike.http.system/store-access-required? config))
    (let [type (:type (ex-data error))]
      (ex-info "A credential-bearing store operation failed."
               (cond-> {:store-id (get-in config [:store :id])}
                 (keyword? type) (assoc :type type))))
    error))
