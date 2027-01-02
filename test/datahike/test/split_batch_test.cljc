(ns datahike.test.split-batch-test
  "Force two commit groups from one evaluation batch, then let another
   writer win the first group's real conditional write."
  (:require #?(:clj [clojure.test :refer [is testing]]
               :cljs [cljs.test :refer-macros [is testing]])
            [clojure.core.async :as a :refer [<!]]
            [datahike.api :as d]
            [datahike.connections :as connections]
            [datahike.constants :as c]
            [datahike.test.async #?(:clj :refer :cljs :refer-macros) [deftest-async]]
            [datahike.writer :as writer]
            [datahike.writing :as w]
            #?(:cljs [is.simm.partial-cps.async :as pa :include-macros true])))

(defn- submit [writer n]
  (writer/dispatch! writer {:op 'transact! :args [{:tx-data [[:db/add (+ c/user0 n) :n n]]}]}))

(defn- values [db]
  (when db (mapv :v (d/datoms db :aevt :n))))

#?(:cljs
   (defn- await-drain [drained deadline]
     (fn [resolve reject]
       (a/take! (a/go (first (a/alts! [drained deadline])))
                #(if %
                   (pa/invoke-continuation resolve true)
                   (pa/invoke-continuation reject (ex-info "A was never drained" {})))))))

(defn- observed-transact [followers attempts calls drained evaluating deadline]
  (with-meta
    (fn [db args]
      (let [n (last (first (:tx-data args)))
            record (fn [basis]
                     (swap! calls conj [n (values basis)])
                     (:tx-data args))
            args (assoc args :tx-data [[:db.fn/call record]])]
        (swap! attempts conj [n (values db)])
        ;; Enqueue B and C synchronously inside A. With max-batch 2, B
        ;; descends from A and C must open an independent batch.
        (when (and (= n 1) (nil? @followers))
          (reset! followers (mapv #(submit (:writer db) %) [2 3])))
        ;; B cannot return to the queue until A was drained alone.
        (when (= n 2) (a/put! evaluating true))
        #?(:clj (do
                  (when (and (= n 2) (not (first (a/alts!! [drained deadline]))))
                    (throw (ex-info "A was never drained" {})))
                  (w/transact! db args))
           :cljs (pa/async
                  (when (= n 2) (pa/await (await-drain drained deadline)))
                  (pa/await (w/transact-async db args))))))
    #?(:clj {} :cljs {::writer/suspendable true})))

(defn- hold-first-commit [id drained resume deadline retries]
  (let [commit w/commit!
        held? (atom false)
        stale (atom nil)]
    (fn
      ([db parents] (commit db parents))
      ([db parents sync? cid rev flushed]
       (if (and (= id (get-in db [:config :store :id])) (compare-and-set! held? false true))
         (do
           (when (= 2 retries) (reset! stale rev))
           (a/put! drained [(values db) rev])
           ;; transactions go on only once the indexes are flushed
           (flushed db)
           (a/go
             (if (first (a/alts! [resume deadline]))
               (<! (commit db parents sync? cid rev flushed))
               (ex-info "Peer did not publish" {}))))
         ;; Force one more real revision mismatch on the first replay.
         ;; A peer writes [0]. Only our replay contains both 0 and 1.
         (let [old @stale
               repeat? (and old (= id (get-in db [:config :store :id]))
                            (= [0 1] (take 2 (values db)))
                            (compare-and-set! stale old nil))]
           (commit db parents sync? cid (if repeat? old rev) flushed)))))))

(defn- compete [cfg retries drained resume deadline]
  (a/go
    (let [attempts (atom [])
          calls (atom [])
          followers (atom nil)
          evaluating (a/promise-chan)
          observe (observed-transact followers attempts calls drained evaluating deadline)
          conn (with-redefs [writer/default-write-fn-map (assoc writer/default-write-fn-map 'transact! observe)]
                 (d/connect cfg))
          registry (atom {})
          peer (binding [connections/*connections* registry] (d/connect cfg))
          events (atom [])
          replay? (pos? retries)]
      (try
        (is (not (identical? conn peer)))
        ;; Dereferencing the public connection would refresh its head and
        ;; mask the original bug, where the cached revision was still nil.
        (is (nil? (::w/head-revision @(:wrapped-atom conn))))
        (d/listen-commits conn ::commits #(swap! events into (:tx-reports %)))
        (let [a (submit (:writer @(:wrapped-atom conn)) 1)
              [[snapshot revision]] (a/alts! [drained deadline])
              [started] (a/alts! [evaluating deadline])]
          (is (= [1] snapshot) "the committing group contains only A")
          (is (some? revision) "A is fenced")
          (is (true? started) "B is evaluating before A is rejected")
          (when (and started revision)
            (let [[winner] (a/alts! [(submit (:writer @(:wrapped-atom peer)) 0) deadline])]
              (is (= [0] (values (:db-after winner))))
              (a/put! resume true))
            (let [[b c] @followers
                  [ra] (a/alts! [a deadline])
                  [rb] (a/alts! [b deadline])
                  [rc] (a/alts! [c deadline])
                  expected (if replay? [0 1 2 3] [0 3])]
              (if replay?
                (is (= [[0] [0 1]] (mapv #(values (:db-before %)) [ra rb])))
                (is (= [:datahike/head-conflict :datahike/head-conflict]
                       (mapv #(:type (ex-data %)) [ra rb]))))
              (is (= expected (values (:db-after rc))) "C uses a fresh basis")
              ;; A replay can share a durable commit with its followers.
              (let [reports (if replay? [ra rb rc] [rc])]
                (is (= (count reports) (count @events)))
                (is (every? true? (map identical? reports @events))))
              (is (= (concat [[1 []] [2 [1]]]
                             (apply concat (repeat retries [[1 [0]] [2 [0 1]]]))
                             [[3 (if replay? [0 1 2] [0])]])
                     @attempts))
              (is (= @attempts @calls) "the function ran once per attempt on the replay basis")
              ;; A third connection reads storage, independent of either
              ;; writer's published in-memory database.
              (binding [connections/*connections* (atom {})]
                (let [reader (d/connect cfg)]
                  (try (is (= expected (values @(:wrapped-atom reader))))
                       (finally (d/release reader true))))))))
        :complete
        (finally
          (a/close! resume)
          (a/close! drained)
          (binding [connections/*connections* registry] (d/release peer true))
          (d/release conn true))))))

(deftest-async split-batch-conflict
  (doseq [retries [0 1 2]]
    (testing (str "head-conflict-retries " retries)
      (let [id (random-uuid)
            cfg {:store {:backend :memory :id id} :schema-flexibility :read
                 :writer {:backend :self :writer-ownership :shared :max-batch 2
                          :head-conflict-retries retries :head-conflict-backoff-ms 0}}
            drained (a/promise-chan)
            resume (a/promise-chan)
            deadline (a/timeout 15000)]
        #?(:clj (d/create-database cfg) :cljs (<! (d/create-database cfg)))
        (try
          ;; JVM with-redefs introduces a function boundary around the body.
          (with-redefs [w/commit! (hold-first-commit id drained resume deadline retries)]
            (let [run (compete cfg retries drained resume deadline)
                  [result port] (#?(:clj a/alts!! :cljs a/alts!) [run deadline])]
              (is (and (= run port) (= :complete result)) "all callbacks completed before the deadline")))
          (finally
            (a/close! resume)
            (a/close! drained)
            #?(:clj (d/delete-database cfg) :cljs (<! (d/delete-database cfg)))))))))
