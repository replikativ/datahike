(ns datahike.http.git
  "Optional Git server over the standalone server's catalog. Experimental.

   A database with a Geschichte repository in it can be cloned, fetched and pushed
   to at `<prefix>/<name>.git`, and answers questions about its history and code
   at `<prefix>/<name>/-/<question>`. Pushing to a database without anything in it
   makes it one. Geschichte speaks the protocol; the HTTP server owns the
   connections, and its permissions apply: `:read` to clone, `:transact` to push.

   Geschichte is loaded only when `:git` is configured, and has to be on the
   classpath then (the `:git-server` alias)."
  (:require
   [clojure.string :as str]
   [datahike.api :as d]
   [datahike.http.catalog :as catalog]
   [datahike.http.middleware :as middleware]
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

(defn- database [entry]
  {:store-id (parse-uuid (:store-id entry)) :branch :db})

(defn- may? [config system {:keys [principal repository op]}]
  (boolean
   (when-let [entry (and principal (system/active-entry system repository))]
     ((:authorize config) {:op (case op :read :read :write :transact)
                           :principal principal
                           :db (database entry)
                           :payload nil}))))

(defn- used?
  "Whether a database has anything of its own in it."
  [db]
  (boolean (some #(not= :db/txInstant (:a %)) (d/datoms db :eavt))))

(defn- open!
  "The object store of the repository in a cataloged database, or nil."
  [{:keys [opened connections policy system]} name create?]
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
          service {:opened (atom {}) :connections connections :system system :indexer indexer
                   :policy (merge (select-keys git [:database-overrides])
                                  (select-keys config [:create-database :resolve-store]))}
          credentials (geschichte 'geschichte.server/credentials)
          validators (middleware/validators config)
          handler ((geschichte 'geschichte.server/handler)
                   {:open #(open! service % false)
                    :create! #(open! service % true)
                    :principal #(principal credentials validators %)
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
      (assoc config service-key (assoc service :handler handler :prefix prefix :subscription subscription)))))

(defn wrap
  "Answer requests below the prefix of the Git server. They bypass the API's gate,
   which reads every body into memory first; packs are streamed, and limited by
   `:max-pack-bytes`."
  [handler config]
  (if-let [{git :handler :keys [prefix]} (get config service-key)]
    (fn [{:keys [uri] :as request}]
      (if (str/starts-with? uri (str prefix "/")) (git request) (handler request)))
    handler))

(defn close! [config]
  (when-let [{:keys [opened indexer subscription] :as service} (get config service-key)]
    (system/unsubscribe! config subscription)
    (when indexer ((geschichte 'geschichte.server.queries/close!) indexer))
    (run! #(forget! service %) (keys @opened))))
