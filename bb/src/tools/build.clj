(ns tools.build
  (:refer-clojure :exclude [compile])
  (:require
    [babashka.fs :as fs]
    [babashka.process :as p]
    [cheshire.core :as json]
    [clojure.string :as str]
    [clojure.tools.build.api :as b]
    [selmer.parser :refer [render]]
    [tools.version :as version :refer [read-edn-file]]))

(defn clean [{:keys [target-dir] :as _project-config}]
  (print (str "Cleaning up target directory '" target-dir "'..."))
  (fs/delete-tree target-dir)
  (println "Done."))

(defn basis [{:keys [deps-file aliases] :as _project-config}]
  (b/create-basis (cond-> {:project deps-file}
                    aliases (assoc :aliases aliases))))

(defn artifact-basis
  "The resolved basis after removing dependencies deliberately omitted from a
   published artifact. Compilation still uses the full basis."
  [{:keys [basis-exclusions] :as project-config}]
  (cond-> (basis project-config)
    (seq basis-exclusions) (update :libs #(apply dissoc % basis-exclusions))))

(defn write-version-resource
  "Writes version and commit resources for embedding in builds."
  [repo-config]
  (let [version (version/string repo-config)
        git-sha (version/current-commit)]
    (print "Writing build metadata resources...")
    (fs/create-dirs "resources")
    (spit "resources/DATAHIKE_VERSION" version)
    (spit "resources/DATAHIKE_GIT_SHA" git-sha)
    (println "Done. Version:" version "Git SHA:" git-sha)))

(defn compile-java
  ([] (compile-java (read-edn-file "config.edn")))
  ([{:keys [class-dir java-src-dirs] :as project-config}]
   (print (str "Compiling Java classes saving them to '" class-dir "'..."))
   (b/javac {:src-dirs java-src-dirs
             :class-dir class-dir
             :basis (basis project-config)
             :javac-opts ["--release" "8"
                          "-Xlint:deprecation"]})
   (println "Done.")))

(defn compile-java-tests
  "Compile the Java API's JUnit tests against the compiled API.

   tools.build's javac puts only the dependencies' paths on the classpath, not
   the project's own :paths, so it cannot see target/classes; and it reports
   compiler errors without failing. Call javac directly with the whole basis
   classpath instead, and fail on a non-zero exit."
  [{:keys [class-dir java-src-dirs] :as project-config}]
  (print (str "Compiling Java tests saving them to '" class-dir "'..."))
  (fs/create-dirs class-dir)
  (let [classpath (str/join java.io.File/pathSeparator
                            (:classpath-roots (basis project-config)))
        sources (->> java-src-dirs
                     (mapcat #(fs/glob % "**.java"))
                     (map str))
        args (into ["--release" "8" "-classpath" classpath "-d" class-dir] sources)
        args-file (fs/create-temp-file {:prefix "datahike-javac-" :suffix ".args"})]
    (try
      ;; The full test classpath can exceed Windows' command-line limit.
      ;; Quote each argument and escape backslashes for javac's argument-file parser.
      (spit (str args-file) (str/join "\n" (map pr-str args)))
      (let [{:keys [exit]} @(p/process ["javac" (str "@" args-file)] {:inherit true})]
        (when-not (zero? exit)
          (throw (ex-info "Compiling the Java tests failed" {:exit exit}))))
      (finally
        (fs/delete-if-exists args-file))))
  (println "Done."))

(defn compile-clojure [{:keys [class-dir src-dirs compile-opts] :as project-config}]
  (print (str "Compiling Clojure namespaces saving them to '" class-dir "'..."))
  (b/compile-clj (cond-> {:src-dirs src-dirs
                          :class-dir class-dir
                          :basis (basis project-config)}
                   compile-opts (assoc :compile-opts compile-opts)))
  (println "Done."))

(defn native-image-bin
  "The `native-image` program the build will run, or nil.

   GRAALVM_HOME first, then PATH, and `native-image.cmd` on Windows. `ni-check`
   and `ni-cli` both resolve it through here: checking for the program one way
   and running it another is how a check once passed on a runner that then could
   not build."
  []
  (let [windows? (str/starts-with? (System/getProperty "os.name") "Windows")
        filename (if windows? "native-image.cmd" "native-image")
        home (System/getenv "GRAALVM_HOME")
        candidates (concat (when home
                             [(fs/path home "bin" filename)
                              (fs/path home filename)])
                           (when-let [w (fs/which filename)] [w]))]
    (some-> (first (filter fs/exists? candidates)) str)))

(defn pom-path [{:keys [class-dir lib] :as _project-config}]
  (b/pom-path {:lib lib
               :class-dir class-dir}))

(defn pom [{:keys [pom-template scm] :as repo-config}
           {:keys [class-dir lib src-dirs] :as project-config}]
  (print (str "Creating pom file from template at '" pom-template "'..."))
  (b/write-pom {:src-pom pom-template
                :src-dirs src-dirs
                :class-dir class-dir
                :lib lib
                :version (version/string repo-config)
                :basis (artifact-basis project-config)
                :scm (assoc scm :tag (version/sha))})
  (println "Done." "Saved to" (pom-path project-config)))

(defn jar-path [repo-config {:keys [target-dir jar-pattern] :as project-config}]
  (str target-dir "/" (render jar-pattern {:project project-config
                                           :repo repo-config
                                           :version-str (version/string repo-config)})))

(defn lib-path [repo-config {:keys [target-dir jar-pattern] :as project-config}]
  (str target-dir "/" (render jar-pattern {:project project-config
                                           :repo repo-config
                                           :version-str (version/string repo-config)})))

(defn jar
  "Builds jar file"
  [repo-config {:keys [class-dir target-dir src-dirs resource-dir class-exclusions vendored-deps]
                :as project-config}]
  (print (str "Packaging jar at '" target-dir "'..."))
  (doseq [path class-exclusions]
    (fs/delete-if-exists (fs/path class-dir path)))
  (let [resolved (basis project-config)]
    (doseq [coordinate vendored-deps
            :let [paths (get-in resolved [:libs coordinate :paths])]]
      (when-not (seq paths)
        (throw (ex-info (str "Vendored dependency has no resolved paths: " coordinate)
                        {:coordinate coordinate})))
      (b/copy-dir {:src-dirs paths :target-dir class-dir})))
  (b/copy-dir {:src-dirs (filter identity (conj src-dirs resource-dir))
               :target-dir class-dir})
  (b/jar {:class-dir class-dir
          :jar-file (jar-path repo-config project-config)})
  (println "Done."))

(defn uber
  "Builds uber jar file"
  [repo-config {:keys [class-dir target-dir src-dirs resource-dir main] :as project-config}]
  (print (str "Packaging uber jar at '" target-dir "'..."))
  (b/copy-dir {:src-dirs (filter identity (conj src-dirs resource-dir))
               :target-dir class-dir})
  (b/uber {:class-dir class-dir
           :uber-file (jar-path repo-config project-config)
           :basis (artifact-basis project-config)
           :main main})
  (println "Done."))

(def ^:private windows?
  (str/starts-with? (System/getProperty "os.name") "Windows"))

(defn native-compile [repo-config {:keys [project-target-dir class-path project-name java-interface] :as project-config}]
  (if-let [graalvm-dir (System/getenv "GRAALVM_HOME")]
    (let [native-jar (jar-path repo-config project-config)
          svm-jar (str graalvm-dir "/lib/svm/builder/svm.jar")
          ;; ":" is the POSIX classpath separator; Windows uses ";". Getting this
          ;; wrong makes javac read the whole string as one bogus entry, which
          ;; surfaces as "package clojure.lang does not exist".
          cp-sep (java.io.File/pathSeparator)
          javac (str graalvm-dir "/bin/javac" (when windows? ".exe"))
          native-image (str graalvm-dir "/bin/native-image" (when windows? ".cmd"))
          java-base-file (str/replace java-interface #"LibDatahike\.java$" "LibDatahikeBase.java")]
      (println "Compiling native bindings Java classes.")
      (p/shell javac
               "-cp" (str native-jar cp-sep svm-jar)
               "-d" class-path
               java-base-file java-interface)
      (println "Compiling shared library through native image.")
      (apply p/shell
             (concat
              [native-image
               "-jar" native-jar
               "-cp" class-path
               (str "-o " project-name)
               "--shared"
               "-H:+ReportExceptionStackTraces"
               "-H:+GenerateBuildArtifactsFile"
               "-J-Dclojure.spec.skip-macros=true"
               "-J-Dclojure.compiler.direct-linking=true"
               (str "-H:IncludeResources=" (version/string repo-config))
               "--initialize-at-build-time"
               ;; Same reason as :native-cli in deps.edn: the S3 endpoint rules
               ;; engine resolves through `RuleUrl.parse`, which calls
               ;; `new java.net.URL(..)`, and a native image registers no URL
               ;; protocol handlers by default.
               "--enable-url-protocols=http,https"
               "-H:Log=registerResource:"
               "--verbose"
               "--no-fallback"]
              ;; --no-server is not supported by native-image on Windows.
              (when-not windows? ["--no-server"])
              ;; 6g, not 5g: at 5g the Apple Silicon build filled the heap
              ;; while building the universe (74-76% of that stage in GC even
              ;; when it passed), and about half the time the watchdog saw no
              ;; progress and aborted with exit 30. Fewer workers
              ;; (--parallelism=2) barely moved the peak and cost a third more
              ;; build time; the heap is the image, not the threads.
              ;; And the watchdog waits 30 minutes instead of 10: since the
              ;; suspendable query engine (#1285) the analysis reaches 5.6g of
              ;; this heap on Apple Silicon, the 7.5 GB runner has no more to
              ;; give, and a stage that is mostly GC is slow, not deadlocked.
              ["-J-Xmx6g" "-H:DeadlockWatchdogInterval=30"]))
      (fs/delete-tree project-target-dir)
      (fs/create-dir project-target-dir)
      (->> (slurp "build-artifacts.json")
           (json/parse-string)
           vals
           (apply concat)
           (cons "build-artifacts.json")
           (run! #(fs/move % project-target-dir))))
    (do (println "GRAALVM_HOME not set!")
        (println "Please set GRAALVM_HOME to the root of the graalvm directory on your system.")
        (System/exit 1))))
