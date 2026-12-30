(ns datahike.http.catalog
  "Opening the databases of the standalone server's catalog, for the listeners
   and services that offer them by name."
  (:require
   [datahike.api :as d]
   [datahike.connections :as connections]
   [datahike.credentials :as credentials]
   [datahike.http.stores :as stores]
   [datahike.http.system :as system]
   [datahike.store :as store]))

(defn- deep-merge [left right]
  (merge-with (fn [a b]
                (if (and (map? a) (map? b))
                  (deep-merge a b)
                  b))
              left right))

(defn- redacted-paths
  ([value] (redacted-paths [] value))
  ([path value]
   (cond
     (map? value)
     (mapcat (fn [[key child]] (redacted-paths (conj path key) child)) value)

     (coll? value)
     (mapcat (fn [[index child]] (redacted-paths (conj path index) child))
             (map-indexed vector value))

     (= "REDACTED" value) [path]
     :else [])))

(defn store-id [config]
  (some-> config :store store/store-identity str))

(defn effective-config
  "What to connect to a catalog entry with: its config, completed by what the
   server's policy and `:database-overrides` say of its store."
  [{:keys [database-overrides create-database resolve-store]} entry]
  (let [base (:config entry)
        access-required? (and (not resolve-store) (::system/store-access-required? base))
        base (dissoc base ::system/store-access-required?)
        base (cond
               resolve-store
               (let [id (if-let [sid (:store-id entry)]
                          (parse-uuid (str sid))
                          (get-in base [:store :id]))]
                 (assoc base :store (credentials/resolve-store resolve-store {:id id})))

               (credentials/managed? (:store base))
               (update base :store #(credentials/resolve-store nil %))

               (and (not access-required?)
                    (= :file (get-in base [:store :backend]))
                    (= :file (get-in create-database [:store :backend]))
                    (nil? (get-in base [:store :path])))
               (stores/assign (select-keys create-database [:store]) base)

               :else base)
        override (or (get database-overrides (:name entry))
                     (get database-overrides (:store-id entry))
                     (when-let [name (:name entry)]
                       (get database-overrides (keyword name)))
                     {})
        config   (deep-merge base (cond-> override resolve-store (dissoc :store :backend)))
        unresolved (vec (redacted-paths config))]
    (when (or (seq unresolved)
              (and access-required? (not (seq (:store override)))))
      (throw (ex-info
              (str "Database " (pr-str (:name entry))
                   " needs deployment-side secret overrides before the server can connect")
              {:type :datahike.http/unresolved-database-secrets
               :database (:name entry)
               :store-id (:store-id entry)
               :paths unresolved})))
    config))

(defn connect!
  "A connection from the registry that all of the server shares."
  [connections config]
  (binding [connections/*connections* connections]
    (d/connect config)))

(defn release!
  "Give a connection back. With `wait?`, the last release returns when all has been
   written that was on its way."
  ([connections conn] (release! connections conn false))
  ([connections conn wait?]
   (binding [connections/*connections* connections]
     (if wait? (d/release conn {:sync? true}) (d/release conn)))))
