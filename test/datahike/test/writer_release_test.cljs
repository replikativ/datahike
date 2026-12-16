(ns datahike.test.writer-release-test
  (:require [cljs.test :refer [is testing]]
            [clojure.core.async :as a :refer [<!] :include-macros true]
            [datahike.api :as d]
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
                                      ([db parents sync? cid rev]
                                       (swap! commits inc)
                                       (a/go
                                         (a/put! started true)
                                         (<! resume)
                                         (<! (commit db parents sync? cid rev)))))]
              (let [result (d/transact! conn [[:db/add 101 :amount 42]])]
                (is (true? (first (a/alts! [started deadline]))))
                (d/release conn true)
                (is (= :released @(:wrapped-atom conn)))
                (is (nil? (a/poll! closed)))
                (a/put! resume true)
                (let [[reply] (a/alts! [result deadline])]
                  (if evaluating?
                    (is (= :writer-shut-down (:type (ex-data reply))))
                    (is (= (inc (:max-tx initial)) (get-in reply [:db-after :max-tx])))))
                (is (true? (first (a/alts! [closed deadline]))))
                (is (= :released @(:wrapped-atom conn)))
                (is (= (if evaluating? 0 1) @commits))))
            (let [reader (d/connect cfg)]
              (try (is (= (if evaluating? [] [42]) (mapv :v (d/datoms @reader :eavt 101 :amount))))
                   (finally (d/release reader true))))
            (finally
              (a/close! resume)
              (d/release conn true)
              (<! (d/delete-database cfg)))))))))
