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
   [datahike.constants :as c]
   [datahike.credentials :as credentials]
   [datahike.http.catalog :as catalog]
   [datahike.http.middleware :as middleware]
   [datahike.http.stores :as stores]
   [datahike.http.system :as system]
   [replikativ.logging :as log])
  (:import
   [java.io ByteArrayInputStream]
   [java.util.concurrent ConcurrentHashMap]
   [java.util.function Function]))

(def ^:private service-key ::service)

(defn- geschichte [symbol]
  (try
    (requiring-resolve symbol)
    (catch java.io.FileNotFoundException e
      (throw (ex-info ":git needs org.replikativ/geschichte on the classpath"
                      {:type :datahike.http/missing-geschichte} e)))))

(defn- principal
  "Who asks, by the server's own validators. Git sends a user name and a password,
   which is taken for the token, or what a validator expects as `Bearer`."
  [credentials validators request]
  (let [{:keys [secret]} (credentials request)]
    (some #(middleware/authenticate validators %)
          (cons request
                (when secret
                  (for [scheme ["token " "Bearer "]]
                    (assoc-in request [:headers "authorization"] (str scheme secret))))))))

(def ^:private ^:dynamic *request*
  "What is known of the request that is being answered: its `:principal`, whether
   it only asks (`:get?`), and in `:authorized` the store id that permission was
   given for, nil for a name without a database."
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
     (let [entry (system/active-entry system repository)]
       (vreset! (:authorized *request*) (:store-id entry))
       (if entry
         ((:authorize config) {:op (case op :read :read :write :transact)
                               :principal principal
                               :db (database entry)
                               :payload nil})
         ;; Reading then finds nothing, and writing creates it.
         (when (creates? config system repository)
           ((:authorize config) {:op :create :principal principal :db nil
                                 :payload [{:name repository}]})))))))

(defn- used?
  "Whether a database has anything of its own in it."
  [db]
  (let [instant (d/entid db :db/txInstant)]
    (boolean (some #(and (< c/tx0 (:tx %)) (not= instant (:a %))) (d/datoms db :eavt)))))

(defn- lock-of [{:keys [^ConcurrentHashMap locks]} id]
  (.computeIfAbsent locks id (reify Function (apply [_ _] (Object.)))))

(defn- create-database!
  "Create and catalog a database for the repository `name`, as `create-database`
   does for a client, unless someone else was faster."
  [{:keys [config connections system] :as service} name]
  (locking (lock-of service [:name name])
    (when (and (not (system/active-entry system name)) (creates? config system name))
      (let [{:keys [principal authorized]} *request*
            policy (:create-database config)
            requested (stores/assign policy (assoc ((geschichte 'geschichte.projection/default-config))
                                                   :name name
                                                   :store (assoc (:store policy) :id (random-uuid))))]
        ((get config system/prepare-register-key) (credentials/without-access requested) principal)
        (binding [connections/*connections* connections]
          (let [created (d/create-database requested)]
            (try
              ((get config system/register-key) (credentials/without-access created) principal)
              (vreset! authorized (catalog/store-id created))
              (catch Throwable e
                (d/delete-database created)
                (throw e)))))
        (log/info :datahike/git-database-created {:database name})))))

(defn- empty-repository
  "The object store of a repository without anything in it. Git asks what is there
   before it pushes, which should not make a database yet."
  [{:keys [blank]}]
  (locking blank
    (or (:store @blank)
        (let [config (assoc ((geschichte 'geschichte.projection/default-config))
                            :store {:backend :memory :id (random-uuid)})
              conn (do (d/create-database config) (d/connect config))]
          ((geschichte 'geschichte.repo/init!) conn)
          (:store (reset! blank {:conn conn :store ((geschichte 'geschichte.git.store/open) conn)}))))))

(defn- close-repository! [{:keys [connections]} {:keys [conn store]}]
  ((geschichte 'geschichte.git.store/close!) store)
  ;; The index may be in the middle of a transaction, and files that it writes
  ;; after its database was deleted would stay.
  (try (catalog/release! connections conn true)
       (catch Exception e
         ;; No reason to keep a database that someone wants to delete.
         (log/error :datahike/git-last-write-failed {:error-class (.getName (class e))}))))

(defn- live?
  "Whether nobody else released the connection, as deleting its database does."
  [{:keys [conn]}]
  (try (some? @conn) (catch Exception _ false)))

(defn- connect-repository!
  "Open the repository in a database, or make one in it with `create?`. Returns the
   `:conn` and the object `:store`, `:empty` for a database that could become one,
   or nil for one that has other data."
  [{:keys [connections policy]} {:keys [name store-id] :as entry} create?]
  (let [config (try (catalog/effective-config policy entry)
                    ;; What its data say of access must not be told either.
                    (catch Throwable e (throw (credentials/store-error (:config entry) e))))]
    (try
      (let [conn (catalog/connect! connections config)
            opened (try
                     (cond
                       ((geschichte 'geschichte.query/initialized?) @conn) :repository
                       (used? @conn) nil
                       create? (do ((geschichte 'geschichte.repo/init!) conn)
                                   ((geschichte 'geschichte.repo/set-config!) conn "core.bare" "true")
                                   (log/info :datahike/git-repository-created {:database name :store-id store-id})
                                   :repository)
                       :else :empty)
                     (catch Throwable e
                       (catalog/release! connections conn)
                       (throw e)))]
        (if (= :repository opened)
          {:conn conn :store ((geschichte 'geschichte.git.store/open) conn)}
          (do (catalog/release! connections conn) opened)))
      (catch Throwable e
        (throw (credentials/store-error config e))))))

(defn- open!
  "The object store of the repository `name`, or nil. A push (`write?`) makes one
   where it can."
  [{:keys [opened system config] :as service} name write?]
  (let [{:keys [get? authorized]} *request*
        create? (and write? (not get?))]
    (when create? (create-database! service name))
    (if-let [{id :store-id} (system/active-entry system name)]
      ;; Permission was given for this database, and not for one that has
      ;; got the name since.
      (when (= id @authorized)
        (locking (lock-of service id)
          (let [found (get @opened id)]
            (if (and found (live? found))
              (:store found)
              (do
                (when found
                  (swap! opened dissoc id)
                  (try (close-repository! service found) (catch Exception _)))
                ;; It may be on its way out: `forget!` waits for this lock.
                (when-let [entry (system/active-entry system name)]
                  (when (= id (:store-id entry))
                    (let [repository (connect-repository! service entry create?)]
                      (cond
                        (map? repository) (:store (get (swap! opened assoc id repository) id))
                        (and write? (= :empty repository)) (empty-repository service))))))))))
      (when (and write? get? (creates? config system name))
        (empty-repository service)))))

(defn- forget! [{:keys [opened] :as service} id]
  (locking (lock-of service id)
    (when-let [repository (get @opened id)]
      (swap! opened dissoc id)
      (close-repository! service repository))))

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
          _ (when (= "/" prefix)
              (throw (ex-info ":git needs a :prefix, as the API has the other paths"
                              {:type :datahike.http/invalid-config :prefix (:prefix git)})))
          index? (not (false? (:index? git)))
          indexer (when index? ((geschichte 'geschichte.server.queries/indexer)))
          service {:opened (atom {}) :locks (ConcurrentHashMap.) :blank (atom nil)
                   :connections connections :system system :indexer indexer :config config
                   :policy (merge (select-keys git [:database-overrides])
                                  (select-keys config [:create-database :resolve-store]))}
          credentials (geschichte 'geschichte.server/credentials)
          validators (middleware/validators config)
          handler ((geschichte 'geschichte.server/handler)
                   {:open #(open! service % false)
                    :create! #(open! service % true)
                    :principal (fn [_] (:principal *request*))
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
    (fn [{:keys [uri request-method] :as request}]
      (if (str/starts-with? uri (str prefix "/"))
        (try
          (binding [*request* {:principal (principal request)
                               :get? (contains? #{:get :head} request-method)
                               :authorized (volatile! nil)}]
            (git request))
          (catch Exception e
            (log/error :datahike/git-request-failed {:uri uri :error-class (.getName (class e)) :message (ex-message e)})
            {:status 500
             :headers {"Content-Type" "text/plain; charset=utf-8" "Cache-Control" "no-store"}
             :body (ByteArrayInputStream. (.getBytes "The server could not answer this\n" "UTF-8"))}))
        (handler request)))
    handler))

(defn close! [config]
  (when-let [{:keys [opened blank indexer subscription] :as service} (get config service-key)]
    (system/unsubscribe! config subscription)
    (when indexer ((geschichte 'geschichte.server.queries/close!) indexer))
    (run! #(forget! service %) (keys @opened))
    (when-let [{:keys [conn store]} @blank]
      (let [config (:config @conn)]
        ((geschichte 'geschichte.git.store/close!) store)
        (d/release conn)
        (d/delete-database config)))))
