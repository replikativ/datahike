(ns datahike.test.version-check-test
  "Connect refuses a store written by a newer dependency, and nothing else: an
  unknown version never reads as older, and versions order by their numbers."
  (:require [clojure.test :refer [deftest is testing]]
            [datahike.connector :as c]
            [datahike.tools :refer [meta-data]]))

(def ^:private konserve-now (:konserve/version (meta-data)))

(defn- refused? [stored-meta]
  (try (c/version-check {:meta stored-meta :config {}})
       false
       (catch clojure.lang.ExceptionInfo e
         (= :db-was-written-with-newer-konserve-version (:type (ex-data e))))))

(deftest konserve-is-a-released-version-here
  (is (re-matches #"\d+\.\d+\.\d+" (str konserve-now))
      "the checks below compare against the konserve on the classpath"))

(deftest a-newer-store-is-refused
  (is (refused? {:konserve/version "99.0.0"}))
  (let [[major minor patch] (map parse-long (re-seq #"\d+" konserve-now))]
    (testing "one patch release newer"
      (is (refused? {:konserve/version (str major "." minor "." (inc patch))})))
    (testing "a patch number with one more digit is newer, not older"
      (is (refused? {:konserve/version (str major "." minor "." (* 10 (inc patch)))})))))

(deftest an-older-or-equal-store-opens
  (is (not (refused? {:konserve/version konserve-now})))
  (is (not (refused? {:konserve/version "0.1.0"})))
  (testing "a patch number with fewer digits is older, though it sorts after as a string"
    (let [[major minor] (map parse-long (re-seq #"\d+" konserve-now))]
      (is (not (refused? {:konserve/version (str major "." minor ".99")})))))
  (testing "a qualifier does not make a version newer"
    (is (not (refused? {:konserve/version (str konserve-now "-SNAPSHOT")})))))

(deftest an-unknown-version-never-reads-as-older
  (doseq [v [nil "DEVELOPMENT" "unknown"]]
    (is (not (refused? {:konserve/version v})) (pr-str v))))
