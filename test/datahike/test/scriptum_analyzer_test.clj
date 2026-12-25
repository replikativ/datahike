(ns datahike.test.scriptum-analyzer-test
  "How a Scriptum index splits text into words: `:analyzer` in its config."
  (:require [clojure.test :refer [deftest is testing use-fixtures]]
            [datahike.api :as d]
            [datahike.index.entity-set :as es]
            [datahike.index.secondary :as sec]
            [datahike.index.secondary.scriptum]
            [datahike.test.scratch :as scratch]))

(use-fixtures :each scratch/fixture)

(def ^:private texts
  {"snake" "def run(timeout_sec): pass"
   "camel" "function setTimeout(run) {}"
   "numbered" "class HttpServer2 {}"
   "plain" "The timeout is ten seconds"
   "other" "compose the docker file"})

(defn- with-index [config f]
  (let [cfg {:store {:backend :file :id (random-uuid) :path (str (scratch/path) "/words-" (random-uuid))}
             :schema-flexibility :write}]
    (d/create-database cfg)
    (let [conn (d/connect cfg)]
      (try
        (d/transact conn [{:db/ident :doc/name :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                          {:db/ident :doc/text :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one}
                          {:db/ident :idx/text
                           :db.secondary/type :scriptum
                           :db.secondary/attrs [:doc/text]
                           :db.secondary/config (merge {:path (str (scratch/path) "/words-cache-" (random-uuid))} config)}])
        (is (= :ready (get-in @conn [:schema :idx/text :db.secondary/status])))
        (d/transact conn (mapv (fn [[n t]] {:doc/name n :doc/text t}) texts))
        (f conn)
        (finally (d/release conn {:sync? true}))))
    cfg))

(defn- found [conn query]
  (let [db @conn]
    (set (map #(:doc/name (d/entity db %))
              (es/entity-bitset-seq
               (sec/-search (get-in db [:secondary-indices :idx/text])
                            (if (map? query) query {:query query :field :value}) nil))))))

(deftest standard-words
  (with-index {}
    (fn [conn]
      (is (= #{"plain"} (found conn "timeout"))))))

(deftest parts-of-identifiers
  (let [cfg (with-index {:analyzer :identifiers}
              (fn [conn]
                (is (= #{"plain" "snake" "camel"} (found conn "timeout")))
                (is (= #{"snake"} (found conn "timeout_sec")) "as a phrase of its parts")
                (is (= #{"snake"} (found conn "timeoutSec")) "in any style")
                (is (= #{"numbered"} (found conn "server")))
                (is (= #{"numbered"} (found conn "httpserver2")) "the whole identifier")
                (is (= #{"snake"} (found conn "\"run timeout sec\"")) "a phrase across one")
                (is (= #{"camel"} (found conn "settime*")))
                (is (= #{"plain" "snake" "camel"} (found conn {:query "timeout" :fields ["value"]})))
                (testing "a changed text"
                  (d/transact conn [{:doc/name "camel" :doc/text "clearInterval()"}])
                  (is (= #{"plain" "snake"} (found conn "timeout")))
                  (is (= #{"camel"} (found conn "interval"))))))
        conn (d/connect cfg)]
    (testing "after opening the database again"
      (try
        (is (= #{"plain" "snake"} (found conn "timeout")))
        (d/transact conn [{:doc/name "new" :doc/text "read_timeout"}])
        (is (= #{"plain" "snake" "new"} (found conn "timeout")))
        (finally (d/release conn {:sync? true}))))))

(deftest unknown-analyzer
  (is (thrown-with-msg? Exception #"Unknown :analyzer for a Scriptum index: :stemming"
                        (with-index {:analyzer :stemming} identity))))
