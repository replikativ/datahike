(ns datahike.test.commit-ack-test
  "A channel closing without a value is not a publication acknowledgement."
  (:require [cljs.test :refer [is testing]]
            [clojure.core.async :as a :refer [<!] :include-macros true]
            [datahike.api :as d]
            [datahike.test.async :refer-macros [deftest-async]]
            [datahike.writing :as w]
            [konserve.core :as k]
            [konserve.utils :as ku]))

(defn- closed [] (doto (a/chan) a/close!))

(defn- intercept-assoc [fault branch hit!]
  (let [write k/assoc]
    (fn
      ([store key v opts]
       (if (not= key branch)
         (write store key v nil opts)
         (case fault
           (:head :single-head) (hit!)
           :no-revision (do (hit!) (a/go [[nil v] nil]))
           :lost-ack (a/go
                       ;; The write really lands, but the reply goes missing.
                       (let [reply (<! (write store key v nil opts))]
                         (is (some? (second reply)))
                         (hit!)
                         nil))
           (write store key v nil opts))))
      ([store key v meta opts]
       (if (and (map? v)
                (or (and (= fault :schema) (contains? v :schema))
                    (and (= fault :record) (w/stored-db? v))))
         (hit!)
         (write store key v meta opts))))))

(def tx [{:db/ident :amount :db/valueType :db.type/long :db/cardinality :db.cardinality/one}
         [:db/add 101 :amount 42]])

(deftest-async missing-publication-acknowledgements
  (doseq [[fault op] [[:result :commit/result]
                      [:batch :commit/batch]
                      [:schema :commit/schema]
                      [:record :commit/record]
                      [:single-head :commit/head]
                      [:head :commit/head]
                      [:no-revision :commit/head-revision]
                      [:lost-ack :commit/head]]]
    (testing (name fault)
      (let [cfg {:store {:backend :memory :id (random-uuid)}
                 :schema-flexibility :write :commit-graph? true
                 :writer {:backend :self :writer-ownership :shared :max-batch 1}}]
        (<! (d/create-database cfg))
        (let [conn (d/connect cfg)
              before @(:wrapped-atom conn)
              branch (get-in before [:config :branch])
              hits (atom 0)
              hit! #(do (swap! hits inc) (closed))
              events (atom [])
              commit w/commit!
              batch k/multi-assoc]
          (try
            (d/listen-commits conn ::probe #(swap! events conj %))
            (let [[err port]
                  (with-redefs [ku/multi-key-capable? (constantly (not (#{:schema :record :single-head} fault)))
                                k/assoc (intercept-assoc fault branch hit!)
                                k/multi-assoc (fn
                                                ([s kvs opts] (batch s kvs opts))
                                                ([s kvs meta opts]
                                                 (if (= fault :batch) (hit!) (batch s kvs meta opts))))
                                w/commit! (fn
                                            ([db parents] (commit db parents))
                                            ([db parents sync? cid rev]
                                             (if (= fault :result) (hit!) (commit db parents sync? cid rev))))]
                    (let [reply (d/transact! conn tx)]
                      (a/alts! [reply (a/timeout 5000)])))]
              (is (= 1 @hits) "the injection reached the intended write")
              (is (= :async/no-result (:error (ex-data err))) (str "transaction reply on " port))
              (is (= op (:op (ex-data err))))
              (is (empty? @events))
              (is (= (:max-tx before) (:max-tx @(:wrapped-atom conn))))
              (let [[retry] (a/alts! [(d/transact! conn tx) (a/timeout 5000)])]
                (is (= :writer-shut-down (:type (ex-data retry)))))
              ;; A missing head reply is ambiguous. Inspect storage directly,
              ;; bypassing the failed connection and any cached database.
              (let [head (<! (k/get (:store before) branch nil {:sync? false}))]
                (is (= (cond-> (:max-tx before) (= fault :lost-ack) inc) (:max-tx head)))))
            (finally
              (d/release conn true)
              (<! (d/delete-database cfg)))))))))

(deftest-async missing-node-acknowledgement-still-drains-launched-writes
  (let [later (a/chan)
        drained (a/promise-chan)
        result (with-redefs [k/assoc (fn
                                       ([_ _ _ _] (throw (ex-info "unexpected write" {})))
                                       ([_ key _ _ _] (if (= :missing key) (closed) later)))]
                 (w/write-pending-kvs! nil [[:missing 1] [:later 2]] false))]
    (a/put! later [nil 2] #(a/put! drained %))
    (let [[taken] (a/alts! [drained (a/timeout 5000)])
          [err] (a/alts! [result (a/timeout 5000)])]
      (is (true? taken))
      (is (= :async/no-result (:error (ex-data err))))
      (is (= :commit/node (:op (ex-data err)))))
    (a/close! later)))
