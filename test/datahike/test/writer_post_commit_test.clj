(ns datahike.test.writer-post-commit-test
  "What the local writer's commit loop does once a commit has landed.

   A watch on the connection (`add-watch`) runs while the loop publishes the
   new head. It is caller code and it runs after the head is durable, so its
   failure cannot be allowed to change what the callers of the committed
   transactions are told, or whether the writer goes on."
  (:require [clojure.test :refer [deftest testing is]]
            [datahike.api :as d]
            [datahike.metrics :as metrics]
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
            (is (= ::ok (outcome p 20000)) "the caller is told it committed")
            (Thread/sleep 500)
            (is (= 1 (:counter/value (d/pull @conn [:counter/value] e)))
                "one increment was submitted, one is applied"))
          (finally
            (remove-watch conn ::boom)
            (try (d/release conn) (catch Throwable _ nil))
            (try (d/delete-database cfg) (catch Throwable _ nil))))))))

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

(deftest an-error-from-a-watch-leaves-no-caller-waiting
  (testing "an Error from a watch after one commit, with more transactions
            already handed to the commit loop: every one of them commits and
            its caller hears so. They used to wait forever."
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
          (is (= (repeat 8 ::ok) outcomes) (pr-str outcomes))
          (is (= 8 (:counter/value (d/pull @conn [:counter/value] e)))))
        (finally
          (remove-watch conn ::boom)
          (try (d/release conn) (catch Throwable _ nil)))))))

(deftest a-failure-after-the-commit-is-never-a-head-conflict
  (testing "any step after `commit!` has returned, here the commit metric,
            failing with an exception typed like a head conflict: the group
            is durable and must not be handed back to be applied again"
    (let [cfg (shared-cfg {})
          conn (fresh cfg)
          e (get-in (d/transact conn [{:db/id -1 :counter/value 0}]) [:tempids -1])
          original metrics/commit!
          armed (atom true)]
      (try
        (with-redefs [metrics/commit! (fn [& args]
                                        (if (compare-and-set! armed true false)
                                          (throw (ex-info "not a head conflict"
                                                          {:type :konserve/revision-mismatch}))
                                          (apply original args)))]
          (is (not= ::timeout (outcome (d/transact! conn (increment e)) 20000))
              "the caller hears back")
          (is (false? @armed) "the injected failure fired")
          (Thread/sleep 500))
        (try (d/release conn) (catch Throwable _ nil))
        (let [conn (d/connect cfg)]
          (try
            (is (= 1 (:counter/value (d/pull @conn [:counter/value] e)))
                "one increment was submitted, one is stored")
            (finally (d/release conn))))
        (finally (try (d/delete-database cfg) (catch Throwable _ nil)))))))

(deftest max-batch-is-bounded-by-what-the-commit-loop-can-acknowledge
  (testing "the commit loop owes one acknowledgement per transaction of a
            shared batch, and core.async holds at most 1024 of them. A larger
            :max-batch stalled the writer under load; it is refused."
    (let [cfg (shared-cfg {:max-batch 1025})]
      (d/create-database cfg)
      (try
        (is (= :invalid-writer-config-value
               (try (d/release (d/connect cfg)) ::connected
                    (catch clojure.lang.ExceptionInfo e (:type (ex-data e))))))
        (finally (d/delete-database cfg)))))
  (testing "the bound itself is accepted, and so is any batch on an exclusive
            writer, which signals no acknowledgements"
    (doseq [cfg [(shared-cfg {:max-batch 1024})
                 (assoc-in (exclusive-cfg) [:writer :max-batch] 4096)]]
      (let [conn (fresh cfg)]
        (try
          (is (= (repeat 40 ::ok)
                 (mapv #(outcome % 60000)
                       (mapv #(d/transact! conn [{:db/id (- (inc %)) :counter/value %}])
                             (range 40)))))
          (finally
            (try (d/release conn) (catch Throwable _ nil))
            (try (d/delete-database cfg) (catch Throwable _ nil))))))))
