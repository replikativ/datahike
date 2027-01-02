(ns datahike.test.async-query-test
  (:require [cljs.test :refer [is testing] :include-macros true]
            [clojure.core.async :as a :refer [<!]]
            [datahike.api :as d]
            [datahike.db :as db]
            [datahike.db.interface :as dbi]
            [datahike.query :as q]
            [datahike.query.resource :as resource]
            [datahike.query.resolve :as qr]
            [is.simm.partial-cps.async :refer [await] :refer-macros [async]]
            [datahike.test.async :refer-macros [deftest-async]]
            [datahike.test.cold-index :as cold]
            [datahike.test.read-parity :as parity :refer [graph reach-rules]]))

(defn- fixture []
  (d/db-with (db/empty-db {} {:keep-history? true} {:datahike/branching-factor 8})
             (mapv (fn [i] {:db/id (+ 17592186050000 i) :name (str "name-" i) :enabled (odd? i)})
                   (range 1 130))))

(def names-query '[:find ?e :where [?e :name _]])

(deftest-async cold-snapshot-controls
  (let [db (fixture)
        snapshot (cold/snapshot-db! db)
        left (cold/restore-db snapshot)
        right (cold/restore-db snapshot)]
    (is (every? (:roots snapshot) [:eavt :aevt]))
    (is (= 129 (count (d/q names-query db))))
    (is (not= (db/snapshot-id (:db left)) (db/snapshot-id (:db right))))
    (doseq [reader [left right]]
      (is (empty? @(:reads reader)))
      (is (= :storage/sync-read-unavailable
             (try (binding [q/*query-result-cache?* false]
                    (d/q names-query (:db reader)))
                  nil
                  (catch :default e (:error (ex-data e)))))))))

(deftest-async single-scan
  (let [db (fixture)
        snapshot (cold/snapshot-db! db)]
    (doseq [query [names-query
                   '[:find ?e ?v :where [?e :enabled ?v]]
                   '[:find ?e :where [?e :enabled false]]
                   '[:find ?e :where [?e :missing _]]
                   '[:find ?e :where [?e :name "nobody"]]
                   '[:find (count ?e) . :where [?e :name _]]]]
      (testing (pr-str query)
        (let [reader (cold/restore-db snapshot)
              run #(d/q {:query query :args [%] :sync? false})
              expected (d/q query db)]
          (is (= {:value expected :inline? true} (<! (cold/run (run db)))))
          (is (= {:value expected :inline? false} (<! (cold/run (run (:db reader))))))
          (is (seq @(:reads reader))))))))

(defn- names-expr [reader & [opts]]
  (d/q (merge {:query names-query :args [(:db reader)] :sync? false} opts)))

(deftest-async query-envelope-and-demand
  (let [db (fixture)
        snapshot (cold/snapshot-db! db)
        all (cold/restore-db snapshot)
        one (cold/restore-db snapshot)
        none (cold/restore-db snapshot)
        expected (d/q names-query db)]
    (is (= expected (d/q {:query names-query :args [db] :sync? true})))
    (is (= {:sync? false} (d/q '[:find ?m . :in ?m] {:sync? false})))
    (is (= expected (:value (<! (cold/run (names-expr all))))))
    (is (= #{:aevt} (set (map first @(:reads all)))))
    (is (= {:value #{} :inline? true} (<! (cold/run (names-expr none {:limit 0})))))
    (is (empty? @(:reads none)))
    (let [result (:value (<! (cold/run (names-expr one {:limit 1}))))]
      (is (= 1 (count result)))
      (is (contains? expected (first result))))
    (is (< 0 (count @(:reads one)) (count @(:reads all))))
    (let [opts {:order-by '[?e :desc] :offset 2 :limit 3}]
      (is (= (d/q (assoc opts :query names-query :args [db]))
             (:value (<! (cold/run (names-expr (cold/restore-db snapshot) opts)))))))))

(deftest-async query-failures
  (let [snapshot (cold/snapshot-db! (fixture))
        reads (atom 0)
        failed (cold/restore-db snapshot
                                (fn [_ node]
                                  (let [n (swap! reads inc)]
                                    (a/go (if (= 8 n) (ex-info "late" {:error ::late}) node)))))
        limited (cold/restore-db snapshot)
        cancelled (cold/restore-db snapshot)]
    (is (= ::late (-> (<! (cold/run (names-expr failed))) :error ex-data :error)))
    (is (= 8 @reads))
    (let [out (binding [resource/*max-intermediate-slots* 6]
                (cold/run (names-expr limited)))]
      (is (= {:error :query/intermediate-limit :operator :pattern-scan-output :retained 6}
             (select-keys (ex-data (:error (<! out))) [:error :operator :retained]))))
    (is (true? (-> (<! (cold/run (names-expr cancelled {:cancel (atom true)})))
                   :error ex-data :datahike/canceled)))
    (is (empty? @(:reads cancelled)))))

(deftest-async independent-cancellation
  (let [snapshot (cold/snapshot-db! (fixture))
        cancel (atom false)
        reads (atom 0)
        gate (a/promise-chan)
        parked (a/promise-chan)
        reader (cold/restore-db snapshot
                                (fn [_ node]
                                  (if (= 8 (swap! reads inc))
                                    (a/go (a/>! parked true) (<! gate) node)
                                    (a/go node))))
        first-result (cold/run (names-expr reader {:cancel cancel}))]
    (try
      (is (= true (first (a/alts! [parked first-result]))))
      (reset! cancel true)
      (is (= 129 (count (:value (<! (cold/run (names-expr (cold/restore-db snapshot))))))))
      (is (nil? (a/poll! first-result)))
      (finally (a/close! gate)))
    (is (true? (:datahike/canceled (ex-data (:error (<! first-result))))))
    (is (< @reads 15))))

(deftest-async parked-query-timeout
  (let [gate (a/promise-chan)
        settled (a/chan 4)
        resumed (a/promise-chan)
        reader (cold/restore-db (cold/snapshot-db! (fixture))
                                (fn [_ node]
                                  (a/go (<! gate) (a/>! resumed true) node)))
        expr (names-expr reader {:timeout 80})]
    (expr #(a/put! settled [:value %]) #(a/put! settled [:error (ex-data %)]))
    (let [[kind reason] (first (a/alts! [settled (a/timeout 1500)]))]
      (is (= :error kind))
      (is (= :datahike/query-timeout (:type reason)))
      (is (= 1 (count @(:reads reader)))))
    (a/close! gate)
    (is (= true (first (a/alts! [resumed (a/timeout 500)]))))
    (is (nil? (first (a/alts! [settled (a/timeout 100)]))))
    (is (= 1 (count @(:reads reader))))))

(deftest-async request-mode-boundaries
  (let [reader (cold/restore-db (cold/snapshot-db! (fixture)))
        db (:db reader)]
    (doseq [opts [{:stats? true} {:stats? true :limit 0}]]
      (is (= :query/unsupported-async (-> (<! (cold/run (names-expr reader opts))) :error ex-data :error))))
    (doseq [opts [{} {:eid [17592186050001 17592186050002]} {:eids nil} {:eids 1}]]
      (let [request (assoc opts :selector [:name])]
        (is (thrown? js/Error (d/pull-many db request)))
        (is (= :pull/eids (-> (<! (cold/run (d/pull-many db (assoc request :sync? false)))) :error ex-data :error)))))
    (is (= [] (:value (<! (cold/run (d/pull-many db {:selector [:name] :eids [] :sync? false}))))))
    (is (= :pull/database (-> (<! (cold/run (d/pull nil {:selector [:name] :eid 17592186050001 :sync? false}))) :error ex-data :error)))
    (is (empty? @(:reads reader)))))

(deftest-async direct-nested-predicate
  (doseq [reference? [false true]]
    (binding [q/*disable-planner* reference? q/*query-result-cache?* false]
      (is (= #{} (d/q '[:find ?e :where [?e :name ?n]
                        [(datahike.api/pull $ {:selector [:name] :eid 999 :sync? false})]] (graph)))))))

(deftest-async input-only-reads
  (doseq [[query args expected] [['[:find ?x . :in ?x] [42] 42]
                                 ['[:find ?x :in [?x ...]] [[17592186050001 17592186050002 17592186050001]] #{[17592186050001] [17592186050002]}]
                                 ['[:find ?x ?y :in [[?x ?y]]] [[[17592186050001 17592186050002] [17592186050003 17592186050004]]] #{[17592186050001 17592186050002] [17592186050003 17592186050004]}]]]
    (is (= expected (apply d/q query args)))
    (is (= {:value expected :inline? true} (<! (cold/run (d/q {:query query :args args :sync? false})))))))

(deftest-async unsupported-inputs-never-broaden-a-scan
  (let [db (fixture)
        reader (cold/restore-db (cold/snapshot-db! db))]
    (doseq [source [db (:db reader)]
            [query & inputs] [['[:find ?n :where [?e :name ?n] [(custom/side-effect 1) ?foo]]]
                              ['[:find ?n :where [?e :name ?n] (not [?e :enabled false] [(custom/side-effect 1) ?v])]]]]
      (let [expr (d/q {:query query :args (into [source] inputs) :sync? false})]
        (is (= :query/unsupported-async (-> (<! (cold/run expr)) :error ex-data :error)))))
    (is (empty? @(:reads reader)))))

(deftest-async resolver-survives-suspension
  (let [reader (cold/restore-db (cold/snapshot-db! (fixture)))
        expr (d/q {:query '[:find (test-count ?e) . :where [?e :name _]]
                   :args [(:db reader)] :sync? false})
        out (binding [qr/*symbol-resolver* #(when (= 'test-count %) count)]
              (cold/run expr))]
    (is (= {:inline? false :value 129} (<! out)))))

(defn- catch-twice [expr]
  (async
   (loop [n 0]
     (if (= 2 n)
       n
       (let [reason (try (await expr)
                         (catch :default e (:type (ex-data e))))]
         (if (= :datahike/query-timeout reason)
           (recur (inc n))
           reason))))))

(deftest-async caught-timeout-resumes-caller
  (let [gate (a/promise-chan)
        reader (cold/restore-db (cold/snapshot-db! (fixture))
                                (fn [_ node] (a/go (<! gate) node)))
        expr (names-expr reader {:timeout 50})
        caller (catch-twice expr)]
    (is (= {:value 2 :inline? false} (<! (cold/run caller))))
    (a/close! gate)))

(deftest-async long-timeout-does-not-overflow
  (let [reader (cold/restore-db (cold/snapshot-db! (fixture))
                                (fn [_ node] (a/go (<! (a/timeout 3)) node)))]
    (is (= 1 (count (:value (<! (cold/run (names-expr reader {:timeout 2147483648 :limit 1})))))))))

(deftest-async pull-frames
  (let [db (graph)
        snapshot (cold/snapshot-db! db)]
    (doseq [[selector eid] [['[:db/id :name :tags :friend] 17592186050001]
                            ['[:name {:friend ...}] 17592186050001]
                            ['[:name {:friend 17592186050002}] 17592186050001]
                            ['[*] 17592186050001]
                            ['[* {:_friend [:name]}] 17592186050002]
                            ['[:db/id] 999]]]
      (let [reader (cold/restore-db snapshot)
            expected (d/pull db selector eid)
            run #(d/pull % {:selector selector :eid eid :sync? false})]
        (testing (pr-str [selector eid])
          (is (= {:value expected :inline? true} (<! (cold/run (run db)))))
          (is (= {:value expected :inline? false} (<! (cold/run (run (:db reader))))))
          (is (seq @(:reads reader))))))
    (let [ids '(17592186050002 17592186050001 17592186050002 999)
          expected (d/pull-many db [:name] ids)
          reader (cold/restore-db snapshot)
          expr (d/pull-many (:db reader) {:selector [:name] :eids ids :sync? false})]
      (is (= expected (:value (<! (cold/run expr)))))
      (is (= expected (:value (<! (cold/run expr))))))
    (doseq [[eid reason] [[[:name "Ada"] :lookup-ref/unique]
                          [[:code "Z"] :entity-id/missing]
                          [[:code] :lookup-ref/syntax]]]
      (let [reader (cold/restore-db snapshot)
            expr (d/pull (:db reader) {:selector [:name] :eid eid :sync? false})]
        (is (= reason (-> (<! (cold/run expr)) :error ex-data :error)))))))

(deftest-async pull-limit-after-filter
  (let [reader (cold/restore-db (cold/snapshot-db! (graph)))
        view (d/filter (:db reader) (fn [_ datom] (not= "a" (:v datom))))
        expr (d/pull view {:selector '[(limit :tags 1)] :eid 17592186050001 :sync? false})]
    (is (= {:tags ["b"]} (:value (<! (cold/run expr)))))))

(deftest-async query-pull-retains-row-identity
  (let [db (graph)
        snapshot (cold/snapshot-db! db)]
    (doseq [query ['[:find ?e (pull ?e [:name {:friend [:name]}]) :where [?e :name _]]
                   '[:find ?e (pull ?e [:tags]) :where [?e :name _]]
                   '[:find (pull ?e [:name]) (count ?f) :where [?e :friend ?f]]
                   '[:find (pull ?e [:name]) . :where [?e :name "Ada"]]
                   '[:find (pull ?e [:tags]) . :where [?e :name "Beth"]]]]
      (let [reader (cold/restore-db snapshot)
            run #(d/q {:query query :args [%] :sync? false})
            expected (d/q query db)]
        (testing (pr-str query)
          (is (= expected (:value (<! (cold/run (run db))))))
          (is (= {:value expected :inline? false} (<! (cold/run (run (:db reader))))))
          (is (= #{:aevt :eavt} (set (map first @(:reads reader))))))))))

(deftest-async nested-lookup-refs-stay-in-view
  (let [db (d/db-with (db/empty-db {:code {:db/unique :db.unique/identity}
                                    :owner {:db/valueType :db.type/ref
                                            :db/unique :db.unique/identity}})
                      [{:db/id 17592186050001 :code "A"} {:db/id 17592186050002 :owner 17592186050001 :name "Beth"}])
        snapshot (cold/snapshot-db! db)
        eid [:owner [:code "A"]]
        run #(d/pull % {:selector [:name] :eid eid :sync? false})
        filtered (d/filter (:db (cold/restore-db snapshot))
                           (fn [_ datom] (not= (d/entid db :code) (:a datom))))]
    (is (= {:name "Beth"} (d/pull db [:name] eid)))
    (is (= {:name "Beth"} (:value (<! (cold/run (run (:db (cold/restore-db snapshot))))))))
    (is (= :entity-id/missing
           (try (d/pull (d/filter db (fn [_ datom] (not= (d/entid db :code) (:a datom)))) [:name] eid)
                (catch :default e (:error (ex-data e))))))
    (is (= :entity-id/missing (-> (<! (cold/run (run filtered))) :error ex-data :error)))))

(deftest-async query-pull-demand
  (let [db (fixture)
        snapshot (cold/snapshot-db! db)]
    (doseq [query ['[:find (pull ?e [:name]) . :where [?e :name _]]
                   '[:find [(pull ?e [:name]) ?e] :where [?e :name _]]]]
      (let [reader (cold/restore-db snapshot)
            result (<! (cold/run (d/q {:query query :args [(:db reader)] :sync? false})))
            eavt (filter #(= :eavt (first %)) @(:reads reader))]
        (is (= (d/q query db) (:value result)))
        (is (< 0 (count eavt) 10))))))

(deftest-async empty-query-does-not-parse-unused-selector
  (let [reader (cold/restore-db (cold/snapshot-db! (graph)))
        expr (d/q {:query '[:find (pull ?e [123]) . :where [?e :name "absent"]]
                   :args [(:db reader)] :sync? false})]
    (is (= {:inline? false :value nil} (<! (cold/run expr))))))

(deftest-async failed-pull-resumes-recur
  (let [reader (cold/restore-db (cold/snapshot-db! (graph))
                                (fn [_ _] (a/go (ex-info "failure" {:type :datahike/query-timeout}))))
        expr (d/pull (:db reader) {:selector [:name] :eid 17592186050001 :sync? false})]
    (is (= {:value 2 :inline? false} (<! (cold/run (catch-twice expr)))))
    (is (= 2 (count @(:reads reader))))))

(deftest-async query-lookup-refs
  (let [db (graph)
        snapshot (cold/snapshot-db! db)]
    (doseq [[query expected]
            [['[:find ?n :where [[:code "B"] :name ?n]] #{["Beth"]}]
             ['[:find ?e :where [?e :friend [:code "B"]]] #{[17592186050001]}]
             ['[:find ?n :where [[:code "A"] :friend ?f] [?f :name ?n]] #{["Beth"] ["Charles"]}]]]
      (let [reader (cold/restore-db snapshot)
            expr (d/q {:query query :args [(:db reader)] :sync? false})]
        (is (= expected (d/q query db)))
        (is (= {:value expected :inline? false} (<! (cold/run expr))))
        (is (= :avet (ffirst @(:reads reader))))))
    (doseq [query ['[:find ?n :where [[:code "absent"] :name ?n]]
                   '[:find ?e :where [?e :name ?n :bad/tx]]]]
      (let [reader (cold/restore-db snapshot)
            expr (d/q {:query query :args [(:db reader)] :sync? false})]
        (is (= :entity-id/missing (-> (<! (cold/run expr)) :error ex-data :error)))))))

(deftest-async physical-read-routes
  (let [db (graph)
        snapshot (cold/snapshot-db! db)
        join '[:find ?n :where [?e :code "B"] [?e :name ?n]]
        friends-of-friends '[:find ?e ?n :in $ % :where [?e :code "A"] (steps ?e ?n)]
        friend-counts '[[(far ?a ?b (min ?n)) [?a :friend ?b] [(identity 1) ?n]]
                        [(far ?a ?b (min ?n)) (far ?a ?c ?m) [?c :friend ?b] [(inc ?m) ?n]]
                        [(steps ?a (max ?n)) (far ?a _ ?n)]]]
    (doseq [[query args expected routes]
            [[join [] #{["Beth"]} [:planned]]
             [join [] #{["Beth"]} [:planner-disabled]]
             ;; The recursive fixpoint cannot perform storage reads inside a round.
             ['[:find ?e :in $ % :where (reach ?e ?x)]
              ['[[(reach ?a ?b) [?a :friend ?b] [(get-else $ ?a :code false) ?v]]
                 [(reach ?a ?b) [?a :friend ?c] (reach ?c ?b)]]]
              #{[17592186050001] [17592186050002]} [:unsupported-plan]]
             ['[:find ?e :in $ % :where (reach 17592186050001 ?e)] [reach-rules] #{[17592186050001] [17592186050002] [17592186050003]} [:planned]]
             ['[:find ?n :where [?e :name ?n] (not-join [?n] [?o :name ?m] [(< ?m ?n)])] [] #{["Ada"]} [:planned]]
             ;; Is there another one?
             ['[:find ?n :where [?e :name ?n] [?o :name ?m] [(< ?m ?n)]] [] #{["Beth"] ["Charles"] ["Dana"] ["Ellie"]} [:planned]]
             ['[:find ?n :where [?e :name ?n] (or-join [?e ?n] (and [?o :name ?m] [(< ?m ?n)] [?o :friend _]))] [] #{["Beth"] ["Charles"] ["Dana"] ["Ellie"]} [:planned]]
             ['[:find ?m :where [?e :name ?n] [?o :name ?m] [(< ?n ?m)]] [] #{["Beth"] ["Charles"] ["Dana"] ["Ellie"]} [:planned]]
             ;; Two before this one, so that a scan follows the comparison.
             ['[:find ?n :where [?e :name ?n] (or-join [?n] (and [?o :name ?m] [(< ?m ?n)] [?p :name ?l] [(< ?l ?m)]))]
              [] #{["Charles"] ["Dana"] ["Ellie"]} [:planned]]
             ['[:find ?n :where [?e :name ?n] (not-join [?n] [?o :name ?m] [(< ?m ?n)] [?p :name ?l] [(< ?l ?m)])]
              [] #{["Ada"] ["Beth"]} [:planned]]
             ['[:find ?n :where [?e :name ?n] [?o :name ?m] [(< ?m ?n)] [?p :name ?l] [(< ?l ?m)]]
              [] #{["Charles"] ["Dana"] ["Ellie"]} [:planned]]
             [friends-of-friends [friend-counts] #{[17592186050001 2]} [:planned]]
             [friends-of-friends [friend-counts] #{[17592186050001 2]} [:planner-disabled]]
             ['[:find ?n :where [?e :code "B"] [(q [:find ?x . :where [17592186050001 :name ?x]] $) ?n]] [] #{["Ada"]} [:relational :planned]]]
            cold? [false true]]
      (let [seen (atom [])
            source (if cold? (:db (cold/restore-db snapshot)) db)
            run (binding [q/*on-read-route* #(swap! seen conj %)
                          q/*disable-planner* (= [:planner-disabled] routes)]
                  (cold/run (d/q {:query query :args (into [source] args) :sync? false})))]
        (is (= {:value expected :inline? (not cold?)} (<! run)) (pr-str query))
        (is (= routes @seen) (pr-str [query cold? @seen]))))))

(deftest-async ordinary-plans
  (let [db (graph)
        snapshot (cold/snapshot-db! db)]
    (doseq [query ['[:find ?e ?name :where [?e :name ?name] [?e :code "B"]]
                   '[:find ?name ?friend :where [?e :name ?name] [?e :friend ?f] [?f :name ?friend]]
                   '[:find ?name (count ?tag) :where [?e :name ?name] [?e :tags ?tag]]
                   '[:find ?e :where [?e :friend ?e]]
                   '[:find ?e ?f :where [?e :code "A"] [?f :name ?name]]
                   '[:find ?e :where [?e :code "A"] [?f :name "absent"]]
                   '[:find ?name :where [?e :name ?name] [(not= ?name "Ada")]]
                   '[:find ?name :where [?e :name ?name] [(> ?e 2)]]
                   '[:find ?e :where [?e :friend ?f] [(> ?f 1)]]
                   '[:find ?e ?f :where [?e :friend ?f] [(= ?f 2)] [(= ?f 3)]]
                   '[:find (pull ?e [:name]) :where [?e :name ?n] [?e :friend 17592186050002]]]]
      (let [reader (cold/restore-db snapshot)
            run #(d/q {:query query :args [%] :sync? false})
            expected (d/q query db)]
        (testing (pr-str query)
          (is (= {:value expected :inline? true} (<! (cold/run (run db)))))
          (is (= {:value expected :inline? false} (<! (cold/run (run (:db reader))))))
          (is (seq @(:reads reader))))))))

(deftest-async input-relations
  (let [db (graph)
        snapshot (cold/snapshot-db! db)]
    (doseq [[query & args]
            [['[:find ?e :in $ ?s :where [?e :name ?s]] "Ada"]
             ['[:find ?n :in $ ?e :where [?e :name ?n]] 17592186050002]
             ['[:find ?n ?e :in $ ?e :where [?e :name ?n]] [:code "B"]]
             ['[:find ?n :in $ [?e ...] :where [?e :name ?n]] [17592186050001 17592186050002 17592186050003]]
             ['[:find ?e ?n :in $ [?e ...] :where [?e :name ?n]] [17592186050001 [:code "C"]]]
             ['[:find ?n ?e :in $ [?e ?n] :where [?e :name ?n]] [17592186050001 "Ada"]]
             ['[:find ?n ?e :in $ [[?e ?n]] :where [?e :name ?n]] [[17592186050001 "Ada"] [17592186050002 "Wrong"]]]
             ['[:find (pull ?e ?selector) :in $ ?selector :where [?e :name "Beth"]] [:name :code]]
             ['[:find ?n :in $ ?min :where [?e :name ?n] [(> ?e ?min)]] 17592186050002]]]
      (let [reader (cold/restore-db snapshot)
            run #(d/q {:query query :args (into [%] args) :sync? false})
            expected (apply d/q query db args)]
        (testing (pr-str [query args])
          (is (= {:value expected :inline? true} (<! (cold/run (run db)))))
          (is (= {:value expected :inline? false} (<! (cold/run (run (:db reader))))))
          (is (seq @(:reads reader))))))))

(deftest-async input-validation-precedes-demand
  (let [db (graph)
        reader (cold/restore-db (cold/snapshot-db! db))]
    (doseq [query ['[:find ?n :where [false :name ?n]]
                   '[:find ?n :where [true :name ?n]]
                   '[:find ?n :where [[42 "B"] :name ?n]]]]
      (let [run #(d/q {:query query :args [%] :sync? false})]
        (is (= :entity-id/syntax (try (d/q query db) (catch :default e (:error (ex-data e))))))
        (is (= :entity-id/syntax (-> (<! (cold/run (run (:db reader)))) :error ex-data :error)))))
    (is (empty? @(:reads reader)))
    (let [req {:query '[:find ?n ?e :in $ ?e :where [?e :name ?n]] :limit 0}
          args #(assoc req :args [% [:code "Z"]])]
      (is (= :entity-id/missing (try (d/q (args db)) (catch :default e (:error (ex-data e))))))
      (is (= :entity-id/missing
             (-> (<! (cold/run (d/q (assoc (args (:db reader)) :sync? false))))
                 :error ex-data :error)))
      (is (= #{:avet} (set (map first @(:reads reader))))))))

(deftest-async independent-sources
  (let [left (graph)
        right (d/db-with (db/empty-db {:code {:db/unique :db.unique/identity}}
                                      {} {:datahike/branching-factor 8})
                         [{:db/id 17592186050001 :name "Alice" :code "B"}
                          {:db/id 17592186050002 :name "Bob" :code "A"}])
        l (cold/snapshot-db! left)
        r (cold/snapshot-db! right)]
    (doseq [[query expected & inputs]
            [['[:find ?n ?m :in $ $b % :where (named ?n) ($b named ?m)]
              #{["Ada" "Bob"]} '[[(named ?n) [[:code "A"] :name ?n]]]]
             ['[:find ?n ?m :in $ $b :where [?e :name ?n] [$b ?e :name ?m]]
              #{["Ada" "Alice"] ["Beth" "Bob"]}]
             ['[:find ?n ?m :in $a $b :where [$a ?e :code ?c] [$b ?f :code ?c]
                [$a ?e :name ?n] [$b ?f :name ?m]]
              #{["Ada" "Bob"] ["Beth" "Alice"]}]
             ['[:find ?n ?m :in $ $b :where [[:code "A"] :name ?n] [$b [:code "A"] :name ?m]]
              #{["Ada" "Bob"]}]
             ['[:find ?e ?f :in $ $b :where [?e :friend 17592186050001] [$b ?f :name ?v]]
              #{[17592186050002 17592186050001] [17592186050002 17592186050002]}]
             ['[:find ?e :in $ $b :where [?e :friend 17592186050001] [$b ?f :name "missing"]]
              #{}]
             ['[:find ?n (pull $b ?e [:name]) :in $ $b :where [?e :name ?n] [$b ?e :code "A"]]
              [["Beth" {:name "Bob"}]]]]]
      (testing (pr-str query)
        (is (= expected (apply d/q query left right inputs)))
        (doseq [[cold-l? cold-r?] [[true true] [true false] [false true]]]
          (let [a (cold/restore-db l)
                b (cold/restore-db r)
                args [(if cold-l? (:db a) left) (if cold-r? (:db b) right)]
                result (<! (cold/run (d/q {:query query :args (into args inputs) :sync? false})))]
            (is (= {:value expected :inline? false} result))
            (is (= cold-l? (boolean (seq @(:reads a)))))
            (is (= cold-r? (boolean (seq @(:reads b)))))))))))

(deftest-async named-rule-ownership
  (let [snapshot (cold/snapshot-db! (graph))
        primary (cold/restore-db snapshot)
        selected (cold/restore-db snapshot)
        run (fn [query rules]
              (cold/run (d/q {:query query :args [(:db primary) (:db selected) rules] :sync? false})))]
    (is (= :parser/query
           (-> (<! (run '[:find ?x :in $ $b % :where ($other reach 17592186050001 ?x)] reach-rules)) :error ex-data :error)))
    (is (empty? @(:reads primary)))
    (is (empty? @(:reads selected)))
    (is (= #{[17592186050001] [17592186050002] [17592186050003]}
           (:value (<! (run '[:find ?x :in $ $b % :where ($b reach 17592186050001 ?x)] reach-rules)))))
    (is (seq @(:reads selected)))
    (is (empty? @(:reads primary)))
    (let [before @(:reads selected)]
      (is (= #{[17592186050002] [17592186050003]}
             (:value (<! (run '[:find ?x :in $ $b % :where ($b reach 17592186050001 ?x)]
                              '[[(reach ?a ?x) [$ ?a :friend ?x]]])))))
      (is (seq @(:reads primary)))
      (is (= before @(:reads selected))))))

(deftest-async recursive-row-identity
  ;; Distinct answers may have identical printed prefixes.
  (let [db (graph)
        query '[:find ?a ?b :in $ % :where (reach ?a ?b)]
        result (binding [*print-length* 1 q/*query-result-cache?* false]
                 (is (= 6 (count (d/q query db reach-rules))))
                 (cold/run (d/q {:query query :args [db reach-rules] :sync? false})))]
    (is (= 6 (count (:value (<! result))))))
  ;; Re-reading this source would allocate new identities indefinitely.
  (let [calls (atom 0)
        rows (eduction (map (fn [n] (swap! calls inc) [[n] :edge [n]])) [1000])
        out (binding [q/*disable-planner* true resource/*max-intermediate-slots* 500]
              (cold/run (d/q {:query '[:find ?y :in $rows % :where ($rows reach ?x ?y)]
                              :args [rows '[[(reach ?a ?b) [?a _ ?b]]
                                            [(reach ?a ?b) [?a _ ?c] (reach ?c ?b)]]]
                              :sync? false})))]
    (is (= #{[[1000]]} (:value (<! out))))
    (is (= 1 @calls))))

(deftest-async recursive-cold-demand
  (let [db (d/db-with (graph) (mapv (fn [i] {:db/id i :friend (inc i)}) (range 17592186050100 17592186050400)))
        snapshot (cold/snapshot-db! db)
        run (fn [reader options]
              (binding [q/*disable-planner* true resource/*max-intermediate-slots* 150]
                (cold/run (d/q (merge {:query '[:find ?y :in $ % :where (reach 17592186050001 ?y)]
                                       :args [(:db reader) reach-rules] :sync? false} options)))))
        reader (cold/restore-db snapshot)
        cancel (atom false)
        stopped (cold/restore-db snapshot (fn [_ node] (a/go (reset! cancel true) node)))
        failed (cold/restore-db snapshot (fn [_ _] (a/go (ex-info "recursive read" {:error ::page}))))]
    (is (= #{[17592186050001] [17592186050002] [17592186050003]} (:value (<! (run reader {})))))
    (is (seq @(:reads reader)))
    (is (every? #(= :eavt (first %)) @(:reads reader)))
    (is (true? (-> (<! (run stopped {:cancel cancel})) :error ex-data :datahike/canceled)))
    (is (= ::page (-> (<! (run failed {})) :error ex-data :error)))
    (is (= 1 (count @(:reads failed))))))

(deftest-async callbacks-after-suspension
  (let [snapshot (cold/snapshot-db! (graph))
        reader (cold/restore-db snapshot)
        calls (atom [])
        f (fn [x] (swap! calls conj x) (str x "!"))
        out (cold/run (d/q {:query '[:find ?n :in $ ?f :where [?e :code ?c] [(?f ?c) ?n]]
                            :args [(:db reader) f] :sync? false}))]
    (is (= {:value #{["A!"] ["B!"] ["C!"]} :inline? false} (<! out)))
    (is (= ["A" "B" "C"] (sort @calls)))))

(deftest-async distinct-demand-across-attributes
  (let [snapshot (cold/snapshot-db!
                  (d/db-with (db/empty-db) [{:db/id 17592186050001 :a "same" :b "same"}
                                            {:db/id 17592186050002 :a "next" :b "same"}]))]
    (doseq [query ['[:find ?e ?v :where [?e _ ?v]]
                   '[:find ?e :where [?e ?a "same"]]]]
      (let [reader (cold/restore-db snapshot)
            expr (d/q {:query query :args [(:db reader)] :limit 2 :sync? false})]
        (is (= 2 (count (set (:value (<! (cold/run expr)))))))
        (is (seq @(:reads reader)))))))

(deftest-async named-source-literal-validation
  (let [db (graph)
        reader (cold/restore-db (cold/snapshot-db! db))]
    (doseq [eid [nil -1]]
      (let [query (conj '[:find ?v :in $ $b :where] ['$b eid :name '?v])
            expr (d/q {:query query :args [db (:db reader)] :sync? false})]
        (is (= :entity-id/syntax (try (d/q query db db) (catch :default e (:error (ex-data e))))))
        (is (= :entity-id/syntax (-> (<! (cold/run expr)) :error ex-data :error)))))
    (is (empty? @(:reads reader)))))

(deftest-async prefix-through-view-context
  (let [db (graph)
        snapshot (cold/snapshot-db! db)
        reader (cold/restore-db snapshot)
        view (fn [db] (-> db
                          (d/filter (fn [_ d] (not= "a" (:v d))))
                          (d/filter (fn [_ d] (not= "b" (:v d))))))
        prefix #(dbi/datoms (view %) :eavt [17592186050001 :tags] {:sync? false :limit 1})
        expected (vec (dbi/datoms (view db) :eavt [17592186050001 :tags]))]
    (is (= ["c"] (mapv :v expected)))
    (is (= expected (dbi/datoms (view db) :eavt [17592186050001 :tags] {:sync? true :limit 1})))
    (is (= {:inline? false :value expected} (<! (cold/run (prefix (:db reader))))))
    (is (= {:tags ["c"]} (:value (<! (cold/run (d/pull (view (:db reader))
                                                       {:selector '[(limit :tags 1)] :eid 17592186050001 :sync? false})))))))
  (let [reader (cold/restore-db (cold/snapshot-db! (fixture)))
        seen (atom 0)
        hidden (d/filter (:db reader) (fn [_ _] (swap! seen inc) false))
        check! #(when (= 3 @seen) (throw (ex-info "stop" {:error ::stop})))
        expr (dbi/datoms hidden :aevt [:name] {:sync? false :limit 1 :check! check!})]
    (is (= ::stop (-> (<! (cold/run expr)) :error ex-data :error)))
    (is (= 3 @seen)))
  (let [reader (cold/restore-db (cold/snapshot-db! (d/db-with (graph) [[:db/retract 17592186050001 :tags "a"]])))
        view (d/filter (d/history (:db reader)) (constantly true))
        expr (d/pull view {:selector [:name] :eid 17592186050001 :sync? false})]
    (is (= {:inline? false :value {:name "Ada"}} (<! (cold/run expr))))
    (is (some #(= :temporal-eavt (first %)) @(:reads reader)))))

(deftest-async database-function-sources-and-counts
  (let [left (cold/restore-db (cold/snapshot-db! (graph)))
        right (cold/restore-db (cold/snapshot-db! (fixture)))
        expr (d/q {:query '[:find ?e ?v :in $ $b :where [?e :name _]
                            [(missing? $ ?e :code)] [(get-else $b ?e :enabled true) ?v]]
                   :args [(:db left) (:db right)] :count-fns? true :sync? false})
        result (:value (<! (cold/run expr)))]
    (is (= #{[17592186050004 false] [17592186050005 true]} result))
    ;; The planner may schedule the function before or after missing?.
    (is (contains? #{2 5} (get-in (meta result) [:fn-counts 'get-else])))
    (is (not (contains? (:fn-counts (meta result)) 'missing?)))
    (is (= #{:eavt} (set (map first @(:reads right)))))
    (let [expr (d/q {:query '[:find (pull ?e [:name]) ?v :where [?e :name _]
                              [(get-else $ ?e :code false) ?v]]
                     :args [(:db left)] :count-fns? true :sync? false})
          result (:value (<! (cold/run expr)))]
      (is (= 5 (count result)))
      (is (= {'get-else 5} (:fn-counts (meta result)))))))

(deftest-async database-function-failure
  (let [snapshot (cold/snapshot-db! (graph))
        expr (fn [reader & [options]]
               (d/q (merge {:query '[:find ?e ?v :where [?e :name _] [(get-else $ ?e :code false) ?v]]
                            :args [(:db reader)] :sync? false} options)))
        cancel (atom false)
        reader (cold/restore-db snapshot (fn [[idx] node]
                                           (a/go (when (= idx :eavt) (reset! cancel true)) node)))
        limited (binding [resource/*max-intermediate-slots* 10]
                  (cold/run (d/q {:query '[:find ?e ?v :in $ [?e ...] :where [(get-else $ ?e :code false) ?v]]
                                  :args [(:db (cold/restore-db snapshot)) [17592186050001 17592186050002 17592186050003 4 5]] :sync? false})))]
    (is (= :function-production (-> (<! limited) :error ex-data :operator)))
    (is (true? (-> (<! (cold/run (expr reader {:cancel cancel}))) :error ex-data :datahike/canceled)))
    (let [reader (cold/restore-db snapshot)]
      (is (= :query/where
             (-> (<! (cold/run (expr reader {:query '[:find ?v :where [(get-else $ 17592186050001 :code nil) ?v]]})))
                 :error ex-data :error)))
      (doseq [query ['[:find ?e :where [?e :name _] [(get-some $ ?e :_friend) ?v]]
                     '[:find ?e :where [?e :name _] [(get-some $ ?e :db/id) ?v]]]]
        (is (= :query/unsupported-async
               (-> (<! (cold/run (expr reader {:query query}))) :error ex-data :error))))
      (is (empty? @(:reads reader)))
      (testing "an entity without the name has the default"
        (is (= #{["none"]} (:value (<! (cold/run (expr reader {:query '[:find ?v :where [(get-else $ :person/alice :name "none") ?v]]}))))))))))

(deftest-async undeclared-function-attributes
  (do
    (let [db (-> (db/empty-db nil {:schema-flexibility :write})
                 (d/db-with [{:db/ident :name :db/valueType :db.type/string
                              :db/cardinality :db.cardinality/one}])
                 (d/db-with [{:db/id 17592186060000 :name "Alice"}]))
          snapshot (cold/snapshot-db! db)]
      (doseq [[query expected]
              [['[:find ?v :where [(get-else $ 17592186060000 :absent false) ?v]] #{[false]}]
               ['[:find ?a ?v :where [(get-some $ 17592186060000 :absent :name) [?a ?v]]] #{[:name "Alice"]}]
               ['[:find ?e :where [?e :name _] [(missing? $ ?e :absent)]] #{[17592186060000]}]]]
        (let [reader (cold/restore-db snapshot)
              expr (d/q {:query query :args [(:db reader)] :sync? false})]
          (is (= expected (d/q query db)))
          (is (= expected (:value (<! (cold/run expr))))))))))

(deftest-async bound-source-local-keys
  (let [left (graph)
        right (d/db-with (db/empty-db {:code {:db/unique :db.unique/identity}})
                         [{:db/id 17592186050002 :name "Ada-2" :code "A"}])
        l (cold/restore-db (cold/snapshot-db! left))
        r (cold/restore-db (cold/snapshot-db! right))
        query '[:find ?key ?a ?b :in $ $b ?key
                :where [?key :name ?a] [$b ?key :name ?b]]
        key [:code "A"]
        expected #{[key "Ada" "Ada-2"]}]
    (is (= expected (d/q query left right key)))
    (is (= expected (:value (<! (cold/run (d/q {:query query :args [(:db l) (:db r) key] :sync? false}))))))
    (is (= :entity-id/missing
           (-> (<! (cold/run (d/q {:query query :args [(:db l) (:db r) [:code "B"]]
                                   :limit 0 :sync? false}))) :error ex-data :error)))))

(deftest-async portable-function-guard
  (is (= :query/where (try (d/q '[:find ?x :where [(get $ :config) ?x]] (graph))
                           (catch :default e (:error (ex-data e)))))))

(deftest-async query-deadlines
  (let [db (d/db-with (db/empty-db {:flag {:db/index true} :name {:db/index true}})
                      [{:db/id 17592186050001 :flag false :name "A"} {:db/id 17592186050002 :flag true :name "B"}])
        request {:query names-query :args [db] :timeout 0}]
    (is (= :datahike/query-timeout
           (try (d/q request) (catch :default e (:type (ex-data e))))))
    (is (= :datahike/query-timeout
           (-> (<! (cold/run (d/q (assoc request :sync? false)))) :error ex-data :type)))
    (is (= #{[17592186050001] [17592186050002]} (d/q names-query db)))))

(deftest-async rule-read-boundaries
  (let [snapshot (cold/snapshot-db! (graph))
        query '[:find ?a ?b :in $ % :where (reach ?a ?b)]
        run #(d/q (merge {:query query :args [(:db %1) reach-rules] :sync? false} %2))
        reader (cold/restore-db snapshot)
        limited (binding [resource/*max-intermediate-slots* 12]
                  (cold/run (run reader {})))
        cancel (atom false)
        paused (cold/restore-db snapshot (fn [_ node] (a/go (reset! cancel true) node)))]
    (is (= :recursive-rule (-> (<! limited) :error ex-data :operator)))
    (is (true? (-> (<! (cold/run (run paused {:cancel cancel}))) :error ex-data :datahike/canceled)))
    (is (= 6 (count (:value (<! (cold/run (run reader {})))))))))

(deftest-async temporal-read-controls
  (let [[db t1] (parity/timeline)
        snapshot (cold/snapshot-db! db)
        expr (fn [reader opts]
               (d/q (merge {:query '[:find ?e ?n :where [?e :name ?n]]
                            :args [(d/as-of (:db reader) t1)] :sync? false} opts)))
        cancel (atom false)
        reader (cold/restore-db snapshot (fn [_ node] (a/go (reset! cancel true) node)))
        limited (binding [resource/*max-intermediate-slots* 1]
                  (cold/run (expr (cold/restore-db snapshot) {})))]
    (is (= {:error :query/intermediate-limit :operator :temporal-scan :retained 1}
           (select-keys (ex-data (:error (<! limited))) [:error :operator :retained])))
    (is (true? (-> (<! (cold/run (expr reader {:cancel cancel}))) :error ex-data :datahike/canceled)))
    (is (= 1 (count @(:reads reader))))))

(defn- eavt-leaf? [snapshot [idx address]]
  (and (= :eavt idx) (nil? (get-in snapshot [:roots idx :nodes address :addresses]))))

(deftest-async batch-read-boundaries
  (let [snapshot (cold/snapshot-db! (fixture))
        leaves (atom 0)
        cancel (atom false)
        run (fn [reader]
              (cold/run (d/q {:query '[:find ?n :in $ [?e ...] :where [?e :name ?n]]
                              :args [(:db reader) [17592186050001 17592186050030 17592186050060]] :cancel cancel :sync? false})))
        limited (binding [resource/*max-intermediate-slots* 12]
                  (run (cold/restore-db snapshot)))
        failed (cold/restore-db snapshot
                                (fn [request node]
                                  (a/go (if (and (eavt-leaf? snapshot request) (= 2 (swap! leaves inc)))
                                          (ex-info "late probe" {:error ::late}) node))))
        interrupted (cold/restore-db snapshot
                                     (fn [request node]
                                       (a/go (when (eavt-leaf? snapshot request) (reset! cancel true)) node)))]
    (is (= {:error :query/intermediate-limit :operator :pattern-scan-output :retained 12}
           (select-keys (ex-data (:error (<! limited))) [:error :operator :retained])))
    (is (= ::late (-> (<! (run failed)) :error ex-data :error)))
    (is (= 2 @leaves))
    (is (true? (-> (<! (run interrupted)) :error ex-data :datahike/canceled)))
    (is (= 1 (count (drop-while #(not (eavt-leaf? snapshot %)) @(:reads interrupted)))))))

(deftest-async forward-closure-boundaries
  (let [snapshot (cold/snapshot-db!
                  (d/db-with (graph)
                             (mapv (fn [i] {:db/id i :friend [(inc i)]}) (range 17592186050010 17592186050055))))
        query '[:find ?e :in $ % :where (reach 17592186050010 ?e)]
        run #(cold/run (d/q {:query query :args [(:db %) reach-rules] :sync? false}))
        limited (binding [resource/*max-intermediate-slots* 12] (run (cold/restore-db snapshot)))
        leaves (atom 0)
        failed (cold/restore-db snapshot
                                (fn [request node]
                                  (a/go (if (and (eavt-leaf? snapshot request) (= 2 (swap! leaves inc)))
                                          (ex-info "late frontier" {:error ::late}) node))))]
    (is (= :recursive-rule (-> (<! limited) :error ex-data :operator)))
    (is (= ::late (-> (<! (run failed)) :error ex-data :error)))
    (is (= 2 @leaves))
    (is (= #{:eavt} (set (map first @(:reads failed)))))))

(deftest-async suspended-valid-time-reads
  (let [snapshot (cold/snapshot-db! (first (parity/validity)))
        cancel (atom false)
        run (fn [db] (cold/run (d/q {:query '[:find ?n :where [?e :name ?n]]
                                     :args [(d/valid-at db parity/second-instant)]
                                     :cancel cancel :sync? false})))
        ;; Opening an index may fetch branch nodes before its first leaf.
        ;; Interrupt at the leaf and ensure no further reads start.
        interrupted (cold/restore-db snapshot
                                     (fn [request node]
                                       (a/go (when (eavt-leaf? snapshot request) (reset! cancel true)) node)))]
    (is (true? (-> (<! (run (:db interrupted))) :error ex-data :datahike/canceled)))
    (is (= 1 (count (drop-while #(not (eavt-leaf? snapshot %)) @(:reads interrupted)))))
    (reset! cancel false)
    (let [fail? (atom true)
          reader (cold/restore-db snapshot
                                  (fn [[idx _] node]
                                    (a/go (if (and (= idx :eavt) (compare-and-set! fail? true false))
                                            (ex-info "metadata" {:error ::metadata}) node))))
          view (d/valid-at (:db reader) parity/second-instant)
          expr (d/q {:query '[:find ?n :where [?e :name ?n]] :args [view] :sync? false})]
      (is (= ::metadata (-> (<! (cold/run expr)) :error ex-data :error)))
      (is (= #{["Alice"] ["Beth"] ["Cara"]} (:value (<! (cold/run expr))))))))

(deftest-async valid-time-current-reads-only-transaction-metadata
  (let [source (fixture)
        snapshot (cold/snapshot-db! source)
        {:keys [db reads]} (cold/restore-db snapshot)
        result (<! (cold/run (d/q {:query names-query :args [(d/valid-at db parity/first-instant)] :sync? false})))]
    (is (= (d/q names-query source) (:value result)))
    (is (= 1 (count (filter #(eavt-leaf? snapshot %) @reads))))))
