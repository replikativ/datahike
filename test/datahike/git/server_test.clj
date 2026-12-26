(ns datahike.git.server-test
  "Native Git and the standalone server. Needs the `:git-server` alias: `bb test git`."
  (:require
   [clojure.edn :as edn]
   [clojure.java.io :as io]
   [clojure.java.shell :as shell]
   [clojure.string :as str]
   [clojure.test :refer [deftest is testing]]
   [datahike.http.client :as client]
   [datahike.http.server :as server])
  (:import
   [java.net HttpURLConnection URI]
   [java.nio.file Files]
   [java.nio.file.attribute FileAttribute]))

(defn- run-git [directory & args]
  (apply shell/sh "git" "-C" (str directory) "-c" "user.name=Grace" "-c" "user.email=grace@example.org"
         "-c" "commit.gpgsign=false" "-c" "credential.helper=" "-c" "core.askPass=true" args))

(defn- git [directory & args]
  (let [{:keys [exit out err]} (apply run-git directory args)]
    (when-not (zero? exit) (throw (ex-info err {:args args})))
    (str/trim out)))

(defn- ask [port token path & [method body]]
  (let [^HttpURLConnection connection (.openConnection (.toURL (URI/create (str "http://127.0.0.1:" port path))))]
    (.setRequestProperty connection "authorization" (str "token " token))
    (.setRequestProperty connection "content-type" "application/edn")
    (.setRequestProperty connection "accept" "application/edn")
    (when method (.setRequestMethod connection method))
    (when body
      (.setDoOutput connection true)
      (with-open [out (.getOutputStream connection)] (.write out (.getBytes (pr-str body) "UTF-8"))))
    (let [status (.getResponseCode connection)]
      [status (some-> (if (< status 400) (.getInputStream connection) (.getErrorStream connection)) slurp)])))

(deftest databases-are-git-repositories
  (let [directory (.toFile (Files/createTempDirectory "datahike-git-" (make-array FileAttribute 0)))
        app-id (random-uuid)
        config (fn [name id] {:name name :store {:backend :file :id id :path (str (io/file directory name))}
                              :schema-flexibility :write :keep-history? true})
        app (config "app" app-id)
        people (assoc (config "people" (random-uuid)) :initial-tx [{:db/ident :name :db/valueType :db.type/string
                                                                    :db/cardinality :db.cardinality/one}])
        running (server/start-server
                 {:port 0 :host "127.0.0.1" :join? false :token "secret"
                  :validator (fn [request]
                               (some-> (get-in request [:headers "authorization"])
                                       {"token of-ada" {:sub "ada"} "token of-bob" {:sub "bob"}}))
                  :system-db {:store {:backend :memory}}
                  :git {}})
        port (.getLocalPort ^org.eclipse.jetty.server.ServerConnector (first (.getConnectors ^org.eclipse.jetty.server.Server running)))
        url (fn [token name] (str "http://" (when token (str "x:" token "@")) "127.0.0.1:" port "/git/" name))
        work (io/file directory "work")
        failure (fn [& args] (let [{:keys [exit err]} (apply run-git work args)] (is (not (zero? exit))) err))
        allow! (fn [user relation]
                 (is (= 200 (first (ask port "secret" "/permissions/relationships!" "POST"
                                        [{:operation :touch
                                          :relationship {:subject {:type :user :id user} :relation relation
                                                         :resource {:type :database :id (str app-id)}}}])))))]
    (try
      (doseq [config [app people]]
        (is (= 200 (first (ask port "secret" "/create-database" "POST" [config])))))
      (git directory "init" "-q" "-b" "main" "work")
      (spit (io/file work "core.clj") "(ns core)\n(defn f [] 1)\n(defn g [] (f))\n")
      (spit (io/file work "model.py") "class Task:\n    pass\n\ndef make():\n    return Task()\n")
      (spit (io/file work "notes.md") "# Plans\n\nSee [[people]].\n\n## Next\n\nShip it.\n")
      (git work "add" ".")
      (git work "commit" "-q" "-m" "one")

      (testing "the server's permissions apply"
        (is (str/includes? (failure "push" (url nil "app") "main") "Authentication failed"))
        (is (str/includes? (failure "push" (url "wrong" "app") "main") "Authentication failed"))
        (is (str/includes? (failure "push" (url "of-ada" "app.git") "main") "not found"))
        (allow! "ada" :writer)
        (allow! "bob" :reader)
        (git work "push" "-q" (url "of-ada" "app.git") "main")
        (git directory "clone" "-q" (url "of-bob" "app") "clone")
        (is (= "one" (git (io/file directory "clone") "log" "--format=%s")))
        (is (str/includes? (failure "push" (url "of-bob" "app") "main:x") "403")))

      (testing "only a database without anything in it becomes a repository"
        (is (str/includes? (failure "push" (url "secret" "people") "main") "not found"))
        (is (str/includes? (failure "push" (url "secret" "none") "main") "not found")))

      (testing "questions about the code"
        (let [[status body] (ask port "of-bob" "/git/app/-/uses?name=core/f")]
          (is (= 200 status))
          (is (str/includes? body "(defn g [] (f))")))
        (is (str/includes? (second (ask port "of-bob" "/git/app/-/uses?name=model.Task")) "def make")))

      (testing "a client can query code and documents together with the commits"
        (let [conn (client/connect (assoc (select-keys app [:store])
                                          :remote-peer {:backend :datahike-server :url (str "http://127.0.0.1:" port)
                                                        :token "of-bob"}))]
          (try
            (is (= #{["core.clj" "core" "Grace"] ["core.clj" "f" "Grace"] ["core.clj" "g" "Grace"] ["model.py" "Task" "Grace"]
                     ["model.py" "make" "Grace"] ["notes.md" "Plans" "Grace"] ["notes.md" "Next" "Grace"]}
                   (into #{} (map #(update % 2 (fn [author] (first (str/split author #" "))))
                                  (client/q '[:find ?path ?name ?author
                                              :where
                                              [?change :code.change/path ?path]
                                              [?change :code.change/added ?form]
                                              [?form :code.form/name ?name]
                                              [?change :code.change/commit ?commit]
                                              [?commit :geschichte.commit/author ?author]]
                                            @conn)))))
            (finally (client/release conn)))))

      (testing "it is still a database"
        (let [[status body] (ask port "secret" "/databases")]
          (is (= 200 status))
          (is (str/includes? body "\"app\""))))

      (testing "and can be deleted as one"
        (is (= 200 (first (ask port "secret" "/delete-database" "POST" [app]))))
        (is (str/includes? (failure "ls-remote" (url "secret" "app")) "not found")))
      (finally
        (server/stop-server running)
        (run! io/delete-file (reverse (file-seq directory)))))))

(deftest a-push-makes-the-database
  (let [directory (.toFile (Files/createTempDirectory "datahike-git-" (make-array FileAttribute 0)))
        running (server/start-server
                 {:port 0 :host "127.0.0.1" :join? false :token "secret"
                  :validator (fn [request]
                               (some-> (get-in request [:headers "authorization"])
                                       {"token of-ada" {:sub "ada"}}))
                  :system-db {:store {:backend :memory}}
                  :create-database {:store {:backend :file :path (str (io/file directory "databases"))}}
                  :git {}})
        port (.getLocalPort ^org.eclipse.jetty.server.ServerConnector (first (.getConnectors ^org.eclipse.jetty.server.Server running)))
        url (fn [token name] (str "http://x:" token "@127.0.0.1:" port "/git/" name))
        work (io/file directory "work")
        connect (fn [token config]
                  (client/connect (merge {:remote-peer {:backend :datahike-server :url (str "http://127.0.0.1:" port) :token token}}
                                         config)))
        refused (fn [token config]
                  (try (connect token config) nil
                       (catch clojure.lang.ExceptionInfo error (ex-message error))))
        messages '[:find [?message ...] :where [_ :geschichte.commit/message ?message]]]
    (try
      (git directory "init" "-q" "-b" "main" "work")
      (spit (io/file work "core.clj") "(ns core)\n")
      (git work "add" ".")
      (git work "commit" "-q" "-m" "one")
      (testing "for those who may create one"
        (is (str/includes? (:err (run-git work "push" (url "of-ada" "notes") "main")) "not found"))
        (is (str/includes? (:err (run-git work "ls-remote" (url "secret" "notes"))) "not found") "reading makes none")
        (is (= "[]" (second (ask port "secret" "/databases"))))
        (git work "push" "-q" (url "secret" "team/notes.git") "main")
        (git directory "clone" "-q" (url "secret" "team/notes") "clone")
        (let [[_ body] (ask port "secret" "/databases")]
          (is (str/includes? body "\"team/notes\""))
          (is (str/includes? body ":created-by \"root\"")))
        (is (= 1 (count (.listFiles (io/file directory "databases")))) "where the server keeps them"))
      (testing "and the name is enough to connect"
        (let [conn (connect "secret" {:name "team/notes"})]
          (try (is (= ["one"] (client/q messages @conn)))
               (finally (client/release conn))))
        (is (str/includes? (refused "secret" {:name "none"}) "no database named \"none\""))
        (is (str/includes? (refused "secret" {:name "team/notes" :keep-history? false}) "does not match"))
        (is (= (refused "of-ada" {:name "none"}) (refused "of-ada" {:name "team/notes"}))
            "who may not read it is not told that it is there"))
      (testing "the name of a deleted one is not used again"
        (let [[{:keys [config]}] (edn/read-string (second (ask port "secret" "/databases")))]
          (is (= 200 (first (ask port "secret" "/delete-database" "POST" [config])))))
        (is (str/includes? (:err (run-git work "push" (url "secret" "team/notes") "main")) "not found")))
      (finally
        (server/stop-server running)
        (run! io/delete-file (reverse (file-seq directory)))))))
