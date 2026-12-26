(ns datahike.http.git
  "Optional Git server over the standalone server's catalog. Experimental.

   A database with a Geschichte repository in it can be cloned, fetched and pushed
   to at `<prefix>/<name>.git`, and answers questions about its history and code
   at `<prefix>/<name>/-/<question>`. Pushing to a database without anything in it
   makes it one. Geschichte speaks the protocol; the HTTP server owns the
   connections, and its permissions apply: `:read` to clone, `:transact` to push.
   Where the server chooses the stores (`:create-database {:store …}`), a push to a
   name that is not taken creates the database, for those who may `:create`.

   Geschichte is loaded only when `:git` is configured, and has to be on the
   classpath then (the `:git-server` alias)."
  (:require
   [clojure.string :as str]
   [datahike.api :as d]
   [datahike.connections :as connections]
   [datahike.credentials :as credentials]
   [datahike.http.catalog :as catalog]
   [datahike.http.middleware :as middleware]
   [datahike.http.stores :as stores]
   [datahike.http.system :as system]
   [replikativ.logging :as log]))

(def ^:private service-key ::service)

(defn- geschichte [symbol]
  (try
    (requiring-resolve symbol)
    (catch java.io.FileNotFoundException e
      (throw (ex-info ":git needs org.replikativ/geschichte on the classpath"
                      {:type :datahike.http/missing-geschichte} e)))))

(defn- principal
  "Who asks, by the server's own validators. Git sends a user name and a password,
   which is taken for the token."
  [credentials validators request]
  (let [{:keys [secret]} (credentials request)]
    (middleware/authenticate
     validators
     (cond-> request
       secret (assoc-in [:headers "authorization"] (str "token " secret))))))

(def ^:private ^:dynamic *principal*
  "Who makes the request that is being answered."
  nil)

(defn- database [entry]
  {:store-id (parse-uuid (:store-id entry)) :branch :db})

(defn- creates?
  "Whether a push to `name` can make a database: the server must know where to."
  [config system name]
  (and (get-in config [:create-database :store])
       (not (system/name-taken? system name))))

(defn- may? [config system {:keys [principal repository op]}]
  (boolean
   (when principal
     (if-let [entry (system/active-entry system repository)]
       ((:authorize config) {:op (case op :read :read :write :transact)
                             :principal principal
                             :db (database entry)
                             :payload nil})
       ;; Reading then finds nothing, and writing creates it.
       (when (creates? config system repository)
         ((:authorize config) {:op :create :principal principal :db nil
                               :payload [{:name repository}]}))))))

(defn- used?
  "Whether a database has anything of its own in it."
  [db]
  (boolean (some #(not= :db/txInstant (:a %)) (d/datoms db :eavt))))

(defn- create-database!
  "Create and catalog a database for the repository `name`, as `create-database`
   does for a client."
  [{:keys [config connections]} name]
  (let [policy (:create-database config)
        requested (stores/assign policy (assoc ((geschichte 'geschichte.projection/default-config))
                                               :name name
                                               :store (assoc (:store policy) :id (random-uuid))))]
    ((get config system/prepare-register-key) (credentials/without-access requested) *principal*)
    (binding [connections/*connections* connections]
      (let [created (d/create-database requested)]
        (try
          ((get config system/register-key) (credentials/without-access created) *principal*)
          (catch Throwable e
            (d/delete-database created)
            (throw e)))))
    (log/info :datahike/git-database-created {:database name})))

(defn- open!
  "The object store of the repository in a cataloged database, or nil."
  [{:keys [opened connections policy system config] :as service} name create?]
  (when create?
    (locking opened
      (when (and (not (system/active-entry system name)) (creates? config system name))
        (create-database! service name))))
  (let [entry (system/active-entry system name)
        id (:store-id entry)
        store #(:store (get @opened id))]
    (when entry
      (or (store)
          (locking opened
            (or (store)
                (let [conn (catalog/connect! connections (catalog/effective-config policy entry))
                      ready? (try
                               (or ((geschichte 'geschichte.query/initialized?) @conn)
                                   (when (and create? (not (used? @conn)))
                                     ((geschichte 'geschichte.repo/init!) conn)
                                     ((geschichte 'geschichte.repo/set-config!) conn "core.bare" "true")
                                     (log/info :datahike/git-repository-created {:database name :store-id id})
                                     true))
                               (catch Throwable e
                                 (catalog/release! connections conn)
                                 (throw e)))]
                  (if ready?
                    (let [store ((geschichte 'geschichte.git.store/open) conn)]
                      (swap! opened assoc id {:conn conn :store store})
                      store)
                    (do (catalog/release! connections conn) nil)))))))))

(defn- forget! [{:keys [opened connections]} id]
  (locking opened
    (when-let [{:keys [conn store]} (get @opened id)]
      (swap! opened dissoc id)
      ((geschichte 'geschichte.git.store/close!) store)
      (catalog/release! connections conn))))

(defn configure
  "Prepare the Git server that `:git` asks for in a config that has a system
   database: `:prefix`, \"/git\" by default, `:max-pack-bytes`, and `:index? false`
   to answer no questions about the code. Returns the config."
  [{:keys [git] :as config} connections]
  (if (or (not git) (false? (:enabled? git)))
    config
    (let [system (or (get config system/conn-key)
                     (throw (ex-info ":git requires :system-db"
                                     {:type :datahike.http/missing-system-database})))
          prefix (str "/" (str/replace (or (:prefix git) "/git") #"^/+|/+$" ""))
          index? (not (false? (:index? git)))
          indexer (when index? ((geschichte 'geschichte.server.queries/indexer)))
          service {:opened (atom {}) :connections connections :system system :indexer indexer :config config
                   :policy (merge (select-keys git [:database-overrides])
                                  (select-keys config [:create-database :resolve-store]))}
          credentials (geschichte 'geschichte.server/credentials)
          validators (middleware/validators config)
          handler ((geschichte 'geschichte.server/handler)
                   {:open #(open! service % false)
                    :create! #(open! service % true)
                    :principal (fn [_] *principal*)
                    :may? #(may? config system %)
                    :readers (when index? @(geschichte 'geschichte.server.queries/readers))
                    :indexer indexer
                    :prefix prefix
                    :realm "Datahike"
                    :max-pack-bytes (:max-pack-bytes git (* 2 1024 1024 1024))})
          subscription (system/subscribe! config
                                          (fn [{:keys [event config]}]
                                            (when (= :deleting event)
                                              (forget! service (catalog/store-id config)))))]
      (log/warn :datahike/git-server-experimental {:prefix prefix})
      (assoc config service-key (assoc service :handler handler :prefix prefix
                                         :principal #(principal credentials validators %) :subscription subscription)))))

(defn wrap
  "Answer requests below the prefix of the Git server. They bypass the API's gate,
   which reads every body into memory first; packs are streamed, and limited by
   `:max-pack-bytes`."
  [handler config]
  (if-let [{git :handler :keys [prefix principal]} (get config service-key)]
    (fn [{:keys [uri] :as request}]
      (if (str/starts-with? uri (str prefix "/"))
        (binding [*principal* (principal request)] (git request))
        (handler request)))
    handler))

(defn close! [config]
  (when-let [{:keys [opened indexer subscription] :as service} (get config service-key)]
    (system/unsubscribe! config subscription)
    (when indexer ((geschichte 'geschichte.server.queries/close!) indexer))
    (run! #(forget! service %) (keys @opened))))
