(ns datahike.test.writer-loop-repro-test
  "Reproductions for three review findings on the local writer's commit loop.
   Each test states the behaviour we want; on an unfixed writer it fails."
  (:require [clojure.test :refer [deftest testing is]]
            [datahike.api :as d]
            [datahike.migrate.fs :as fs]))

(def ^:private schema
  [{:db/ident :counter/value :db/valueType :db.type/long
    :db/cardinality :db.cardinality/one}])

(defn- fresh [cfg]
  (d/create-database cfg)
  (let [conn (d/connect cfg)]
    (d/transact conn schema)
    conn))

(defn- exclusive-cfg []
  {:store {:backend :memory :id (random-uuid)}
   :keep-history? true
   :schema-flexibility :write
   :writer {:backend :self :writer-ownership :exclusive}})

(defn- shared-cfg [extra]
  {:store {:backend :file :id (random-uuid)
           :path (fs/temp-store-path! "dh-writer-repro-")}
   :keep-history? true
   :schema-flexibility :write
   :writer (merge {:backend :self :writer-ownership :shared} extra)})

(defn- increment [e]
  [[:db.fn/call (fn [db e]
                  [[:db/add e :counter/value
                    (inc (:counter/value (d/pull db [:counter/value] e)))]])
    e]])

(defn- outcome
  "`::ok`, `::timeout`, or the `:type` (else the class) of the error the caller got."
  [p ms]
  (let [r (try (deref p ms ::timeout) (catch Throwable e e))]
    (cond
      (= ::timeout r) ::timeout
      (instance? Throwable r) (or (:type (ex-data r)) (class r))
      :else ::ok)))

(defn- throw-once-on-publication!
  "Arm a watch on the connection that throws `(make)` the next time the commit
   loop publishes a head, after `delay-ms`."
  [conn delay-ms make]
  (let [armed (atom true)]
    (add-watch conn ::boom
               (fn [_ _ _ _]
                 (when (compare-and-set! armed true false)
                   (when (pos? delay-ms) (Thread/sleep (long delay-ms)))
                   (throw (make)))))))

(deftest a-committed-transaction-is-not-applied-twice
  (doseq [[mode cfg] [[:exclusive (exclusive-cfg)] [:shared (shared-cfg {})]]]
   (testing (str mode ": the commit lands, then publishing it to the connection throws an
            error that looks like a head conflict. The transaction is durable:
            it must not be handed back for another attempt.")
    (let [conn (fresh cfg)
          e (get-in (d/transact conn [{:db/id -1 :counter/value 0}]) [:tempids -1])]
      (try
        (throw-once-on-publication!
         conn 0 #(ex-info "not a head conflict" {:type :konserve/revision-mismatch}))
        (let [p (d/transact! conn (increment e))]
          (is (not= ::timeout (outcome p 20000)) "the caller hears back")
          (Thread/sleep 500)
          (is (= 1 (:counter/value (d/pull @conn [:counter/value] e)))
              "one increment was submitted, one is applied"))
        (finally
          (remove-watch conn ::boom)
          (try (d/release conn) (catch Throwable _ nil))))))))

(deftest a-failure-after-the-commit-does-not-report-the-commit-as-failed
  (testing "an ordinary exception from a connection watch, after the head is
            durable: the caller's transaction did land, and the writer has no
            reason to shut down"
    (let [cfg (exclusive-cfg)
          conn (fresh cfg)
          e (get-in (d/transact conn [{:db/id -1 :counter/value 0}]) [:tempids -1])]
      (try
        (throw-once-on-publication! conn 0 #(ex-info "watch failed" {}))
        (is (= ::ok (outcome (d/transact! conn (increment e)) 20000))
            "the transaction committed, and its caller is told so")
        (remove-watch conn ::boom)
        (is (= ::ok (outcome (d/transact! conn (increment e)) 20000))
            "the writer is still alive for the next one")
        (finally
          (remove-watch conn ::boom)
          (try (d/release conn) (catch Throwable _ nil)))))))

(deftest a-fatal-failure-answers-every-queued-caller
  (testing "an Error after one commit, with more transactions already handed to
            the commit loop: each caller gets an answer, success or failure,
            and none waits forever"
    (let [cfg (exclusive-cfg)
          conn (fresh cfg)
          e (get-in (d/transact conn [{:db/id -1 :counter/value 0}]) [:tempids -1])]
      (try
        ;; The delay lets the transaction loop hand the rest to the commit loop
        ;; while the first publication is still in flight.
        (throw-once-on-publication! conn 500 #(AssertionError. "fatal after commit"))
        (let [pending (mapv (fn [_] (let [p (d/transact! conn (increment e))]
                                      (Thread/sleep 30)
                                      p))
                            (range 8))
              outcomes (mapv #(outcome % 15000) pending)]
          (is (not-any? #{::timeout} outcomes) (pr-str outcomes)))
        (finally
          (remove-watch conn ::boom)
          (try (d/release conn) (catch Throwable _ nil)))))))

(deftest a-large-max-batch-does-not-stall-a-shared-writer
  (testing ":max-batch accepts any positive integer. Above core.async's 1024
            pending puts the commit loop's acknowledgements overflow."
    (let [cfg (shared-cfg {:max-batch 4096})
          conn (fresh cfg)]
      (try
        (let [pending (mapv #(d/transact! conn [{:db/id (- (inc %)) :counter/value %}])
                            (range 3000))
              deadline (+ (System/currentTimeMillis) 240000)
              outcomes (frequencies
                        (mapv #(outcome % (max 1 (- deadline (System/currentTimeMillis))))
                              pending))]
          (is (= {::ok 3000} outcomes) (pr-str outcomes)))
        (finally
          (try (d/release conn) (catch Throwable _ nil))
          (try (d/delete-database cfg) (catch Throwable _ nil)))))))
