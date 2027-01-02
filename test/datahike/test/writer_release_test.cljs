(ns datahike.test.writer-release-test
  (:require [cljs.test :refer [is testing]]
            [clojure.core.async :as a :refer [<!] :include-macros true]
            [datahike.api :as d]
            [datahike.connections :as connections]
            [datahike.test.async :refer-macros [deftest-async]]
            [datahike.writer :as writer]
            [datahike.writing :as w]
            [konserve.store :as ks]))

(defn- paused-evaluation [started resume]
  (with-meta
    (fn [db args]
      (fn [ok err]
        (a/put! started true)
        (a/take! resume (fn [_] ((w/transact-async db args) ok err)))))
    (meta writer/suspendable-transact)))

(deftest-async close-waits-for-outstanding-writer
  (doseq [phase [:evaluating :committing]]
    (testing (name phase)
      (let [started (a/promise-chan)
            resume (a/promise-chan)
            closed (a/promise-chan)
            deadline (a/timeout 6000)
            evaluating? (= phase :evaluating)
            cfg {:store {:backend :memory :id (random-uuid)} :schema-flexibility :read}
            op (if evaluating? (paused-evaluation started resume) writer/suspendable-transact)
            release ks/release-store
            commit w/commit!
            commits (atom 0)]
        (<! (d/create-database cfg))
        (let [conn (d/connect (assoc cfg :writer {:backend :self :write-fn-map {'transact! op}}))
              initial @(:wrapped-atom conn)]
          (try
            (with-redefs [ks/release-store (fn
                                             ([config store]
                                              (when (identical? store (:store initial)) (a/put! closed true))
                                              (release config store {:sync? false}))
                                             ([config store opts] (release config store opts)))
                          w/commit! (fn
                                      ([db parents] (commit db parents))
                                      ([db parents sync? cid rev flushed]
                                       (swap! commits inc)
                                       (a/go
                                         (a/put! started true)
                                         (<! resume)
                                         (<! (commit db parents sync? cid rev flushed)))))]
              (let [result (d/transact! conn [[:db/add 17592186050101 :amount 42]])]
                (is (true? (first (a/alts! [started deadline]))))
                (d/release conn true)
                (is (= :released @(:wrapped-atom conn)))
                (is (nil? (a/poll! closed)))
                (is (= :writer-draining
                       (try (d/connect cfg) nil
                            (catch :default e (:type (ex-data e))))))
                (a/put! resume true)
                (let [[reply] (a/alts! [result deadline])]
                  (is (= (inc (:max-tx initial)) (get-in reply [:db-after :max-tx]))))
                (is (true? (first (a/alts! [closed deadline]))))
                (is (= :released @(:wrapped-atom conn)))
                (is (= 1 @commits))))
            (let [reader (d/connect cfg)]
              (try (is (= [42] (mapv :v (d/datoms @reader :eavt 17592186050101 :amount))))
                   (finally (d/release reader true))))
            (finally
              (a/close! resume)
              (d/release conn true)
              (<! (d/delete-database cfg)))))))))

(deftest-async release-drains-accepted-writes-before-reopen
  (doseq [ownership [:shared :exclusive]]
    (testing (name ownership)
      (let [cfg {:store {:backend :memory :id (random-uuid)}
                 :schema-flexibility :read
                 :writer {:backend :self :writer-ownership ownership :max-batch 3}}
            deadline (a/timeout 10000)]
        (<! (d/create-database cfg))
        (let [conn (d/connect cfg)
              replies (mapv (fn [i] (d/transact! conn [[:db/add (+ 17592186050100 i) :n i]])) (range 20))]
          ;; No yield between submission and release, even on a fresh writer.
          (d/release conn)
          (is (= :released @(:wrapped-atom conn)))
          (let [opening (d/connect cfg {:sync? false})]
            (doseq [reply replies]
              (let [[report] (a/alts! [reply deadline])]
                (is (some? (:db-after report)) (when-not (:db-after report) (str report)))))
            (let [[reader] (a/alts! [opening deadline])]
              (is (some? (:wrapped-atom reader)) (when-not (:wrapped-atom reader) (str reader)))
              (when (:wrapped-atom reader)
                (try
                  (is (= (vec (range 20)) (mapv :v (d/datoms @reader :aevt :n))))
                  (is (= :released @(:wrapped-atom conn)))
                  (finally (d/release reader true))))))
          (<! (d/delete-database cfg)))))))

(deftest-async release-drains-load-and-merge
  (doseq [op [:load :merge]]
    (testing (name op)
      (let [cfg {:store {:backend :memory :id (random-uuid)} :schema-flexibility :read}
            deadline (a/timeout 6000)]
        (<! (d/create-database cfg))
        (let [conn (d/connect cfg)
              reply (case op
                      :load (writer/load-entities conn [[10001 :n 42 536870913 true]])
                      :merge (d/merge-db! conn #{(d/commit-id @conn)} [[:db/add 17592186060001 :n 42]]))]
          (d/release conn)
          (try
            (let [[result] (a/alts! [reply deadline])]
              (is (some? (:db-after result)) (when-not (:db-after result) (str result)))
              (when (:db-after result)
                (let [reader (d/connect cfg)]
                  (try
                    (is (= [42] (mapv :v (d/datoms @reader :aevt :n))))
                    (finally (d/release reader))))))
            (finally (<! (d/delete-database cfg)))))))))

(deftest-async release-keeps-store-open-for-outstanding-gc
  (let [cfg {:store {:backend :memory :id (random-uuid)} :schema-flexibility :read}
        started (a/promise-chan)
        resume (a/promise-chan)
        closed (a/promise-chan)
        deadline (a/timeout 6000)
        gc (fn [_] (a/put! started true) resume)
        release ks/release-store]
    (<! (d/create-database cfg))
    (let [conn (d/connect (assoc cfg :writer {:backend :self :write-fn-map {'gc-storage! gc}}))
          db @(:wrapped-atom conn)
          thread (get-in db [:writer :thread])
          reply (d/gc-storage conn)]
      (try
        (with-redefs [ks/release-store (fn
                                         ([config store]
                                          (when (identical? store (:store db))
                                            (a/put! closed (or (a/poll! reply) :early-close)))
                                          (release config store {:sync? false}))
                                         ([config store opts] (release config store opts)))]
          (let [released (d/release conn {:sync? false})]
            (is (true? (first (a/alts! [started deadline]))))
            ;; The commit loop exits while this channel-returning operation
            ;; is still pending. Only its own registry should wait for it.
            (is (= thread (second (a/alts! [thread deadline]))))
            (is (nil? (a/poll! released)))
            (is (nil? (a/poll! closed)))
            (is (= :writer-draining
                   (try (d/connect cfg) nil
                        (catch :default e (:type (ex-data e))))))
            (binding [connections/*connections* (atom {})]
              (let [peer (d/connect cfg)]
                (is (some? (:wrapped-atom peer)))
                (d/release peer)))
            (a/put! resume :finished)
            (is (= :finished (first (a/alts! [reply deadline]))))
            (is (= :finished (first (a/alts! [closed deadline]))))
            (is (true? (first (a/alts! [released deadline]))))))
        (finally
          (a/close! resume)
          (d/release conn)
          (<! (d/delete-database cfg)))))))

(deftest-async deletion-invalidates-a-suspended-writer
  (let [started (a/promise-chan)
        resume (a/promise-chan)
        deadline (a/timeout 6000)
        cfg {:store {:backend :memory :id (random-uuid)}
             :schema-flexibility :read
             :writer {:backend :self :writer-ownership :exclusive
                      :write-fn-map {'transact! (paused-evaluation started resume)}}}]
    (<! (d/create-database cfg))
    (let [conn (d/connect cfg)
          reply (d/transact! conn [[:db/add 17592186050101 :amount 42]])]
      (try
        (is (true? (first (a/alts! [started deadline]))))
        ;; Deletion bypasses release. The private head must no longer be usable.
        (<! (d/delete-database cfg))
        (is (= :released @(:wrapped-atom conn)))
        (a/put! resume true)
        (is (= :writer-shut-down (:type (ex-data (first (a/alts! [reply deadline]))))))
        (is (false? (<! (d/database-exists? cfg))))
        (finally
          (a/close! resume)
          (d/release conn))))))
