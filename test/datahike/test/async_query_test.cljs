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
            [datahike.test.cold-index :as cold]))

(defn- fixture []
  (d/db-with (db/empty-db {} {:keep-history? true} {:datahike/branching-factor 8})
             (mapv (fn [i] {:db/id i :name (str "name-" i) :enabled (odd? i)})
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
    (is (< (count @(:reads reader)) 10))))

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

(defn- graph []
  (d/db-with
   (db/empty-db {:code {:db/unique :db.unique/identity}
                 :friend {:db/valueType :db.type/ref :db/cardinality :db.cardinality/many}
                 :part {:db/valueType :db.type/ref :db/isComponent true}
                 :tags {:db/cardinality :db.cardinality/many}}
                {:keep-history? true}
                {:datahike/branching-factor 8})
   [{:db/id 1 :name "Ada" :code "A" :tags ["a" "b" "c"] :friend [2 3] :part 4}
    {:db/id 2 :name "Beth" :code "B" :friend [1]}
    {:db/id 3 :name "Charles" :code "C"}
    {:db/id 4 :name "Dana" :part 5}
    {:db/id 5 :name "Ellie"}]))

(deftest-async pull-frames
  (let [db (graph)
        snapshot (cold/snapshot-db! db)]
    (doseq [[selector eid] [['[:db/id :name :tags :friend] 1]
                            ['[:name {:friend [:name]}] [:code "A"]]
                            ['[:name {:_friend [:name]}] 2]
                            ['[:name {:friend ...}] 1]
                            ['[:name {:friend 2}] 1]
                            ['[*] 1]
                            ['[* {:_friend [:name]}] 2]
                            ['[[:name :as :title] (default :age 42) (limit :tags 2)] 1]
                            ['[:name] 999]
                            ['[:db/id] 999]]]
      (let [reader (cold/restore-db snapshot)
            expected (d/pull db selector eid)
            run #(d/pull % {:selector selector :eid eid :sync? false})]
        (testing (pr-str [selector eid])
          (is (= {:value expected :inline? true} (<! (cold/run (run db)))))
          (is (= {:value expected :inline? false} (<! (cold/run (run (:db reader))))))
          (is (seq @(:reads reader))))))
    (let [ids '(2 1 2 999)
          expected [{:name "Beth"} {:name "Ada"} {:name "Beth"}]
          reader (cold/restore-db snapshot)
          expr (d/pull-many (:db reader) {:selector [:name] :eids ids :sync? false})]
      (is (= expected (d/pull-many db {:selector [:name] :eids ids})))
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
        expr (d/pull view {:selector '[(limit :tags 1)] :eid 1 :sync? false})]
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
                      [{:db/id 1 :code "A"} {:db/id 2 :owner 1 :name "Beth"}])
        snapshot (cold/snapshot-db! db)
        eid [:owner [:code "A"]]
        run #(d/pull % {:selector [:name] :eid eid :sync? false})
        filtered (d/filter (:db (cold/restore-db snapshot))
                           (fn [_ datom] (not= :code (:a datom))))]
    (is (= {:name "Beth"} (d/pull db [:name] eid)))
    (is (= {:name "Beth"} (:value (<! (cold/run (run (:db (cold/restore-db snapshot))))))))
    (is (= :entity-id/missing
           (try (d/pull (d/filter db (fn [_ datom] (not= :code (:a datom)))) [:name] eid)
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
        expr (d/pull (:db reader) {:selector [:name] :eid 1 :sync? false})]
    (is (= {:value 2 :inline? false} (<! (cold/run (catch-twice expr)))))
    (is (= 2 (count @(:reads reader))))))

(deftest-async query-lookup-refs
  (let [db (graph)
        snapshot (cold/snapshot-db! db)]
    (doseq [[query expected]
            [['[:find ?n :where [[:code "B"] :name ?n]] #{["Beth"]}]
             ['[:find ?e :where [?e :friend [:code "B"]]] #{[1]}]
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
                   '[:find (pull ?e [:name]) :where [?e :name ?n] [?e :friend 2]]]]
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
             ['[:find ?n :in $ ?e :where [?e :name ?n]] 2]
             ['[:find ?n ?e :in $ ?e :where [?e :name ?n]] [:code "B"]]
             ['[:find ?n :in $ [?e ...] :where [?e :name ?n]] [1 2 3]]
             ['[:find ?e ?n :in $ [?e ...] :where [?e :name ?n]] [1 [:code "C"]]]
             ['[:find ?n ?e :in $ [?e ?n] :where [?e :name ?n]] [1 "Ada"]]
             ['[:find ?n ?e :in $ [[?e ?n]] :where [?e :name ?n]] [[1 "Ada"] [2 "Wrong"]]]
             ['[:find (pull ?e ?selector) :in $ ?selector :where [?e :name "Beth"]] [:name :code]]
             ['[:find ?n :in $ ?min :where [?e :name ?n] [(> ?e ?min)]] 2]]]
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
                         [{:db/id 1 :name "Alice" :code "B"}
                          {:db/id 2 :name "Bob" :code "A"}])
        l (cold/snapshot-db! left)
        r (cold/snapshot-db! right)]
    (doseq [[query expected]
            [['[:find ?n ?m :in $ $b :where [?e :name ?n] [$b ?e :name ?m]]
              #{["Ada" "Alice"] ["Beth" "Bob"]}]
             ['[:find ?n ?m :in $a $b :where [$a ?e :code ?c] [$b ?f :code ?c]
                [$a ?e :name ?n] [$b ?f :name ?m]]
              #{["Ada" "Bob"] ["Beth" "Alice"]}]
             ['[:find ?n ?m :in $ $b :where [[:code "A"] :name ?n] [$b [:code "A"] :name ?m]]
              #{["Ada" "Bob"]}]
             ['[:find ?e ?f :in $ $b :where [?e :friend 1] [$b ?f :name ?v]]
              #{[2 1] [2 2]}]
             ['[:find ?e :in $ $b :where [?e :friend 1] [$b ?f :name "missing"]]
              #{}]
             ['[:find ?n (pull $b ?e [:name]) :in $ $b :where [?e :name ?n] [$b ?e :code "A"]]
              [["Beth" {:name "Bob"}]]]]]
      (testing (pr-str query)
        (is (= expected (d/q query left right)))
        (doseq [[cold-l? cold-r?] [[true true] [true false] [false true]]]
          (let [a (cold/restore-db l)
                b (cold/restore-db r)
                args [(if cold-l? (:db a) left) (if cold-r? (:db b) right)]
                result (<! (cold/run (d/q {:query query :args args :sync? false})))]
            (is (= {:value expected :inline? false} result))
            (is (= cold-l? (boolean (seq @(:reads a)))))
            (is (= cold-r? (boolean (seq @(:reads b)))))))))))

(deftest-async attribute-references
  (let [db (-> (db/empty-db nil {:attribute-refs? true :keep-history? true
                                 :schema-flexibility :write})
               (d/db-with [{:db/ident :name :db/valueType :db.type/string
                            :db/cardinality :db.cardinality/one}])
               (d/db-with [{:db/id 10000 :name "Alice"}]))
        snapshot (cold/snapshot-db! db)]
    (doseq [query ['[:find ?e :where [?e :name "Alice"]]
                   '[:find ?v :where [10000 :name ?v]]
                   '[:find ?a ?v :where [10000 ?a ?v]]
                   '[:find (pull ?e [:name]) :where [?e :name "Alice"]]]]
      (let [reader (cold/restore-db snapshot)
            expr (d/q {:query query :args [(:db reader)] :sync? false})]
        (testing (pr-str query)
          (is (= {:value (d/q query db) :inline? false} (<! (cold/run expr)))))))))

(deftest-async distinct-demand-across-attributes
  (let [snapshot (cold/snapshot-db!
                  (d/db-with (db/empty-db) [{:db/id 1 :a "same" :b "same"}
                                            {:db/id 2 :a "next" :b "same"}]))]
    (doseq [query ['[:find ?e ?v :where [?e _ ?v]]
                   '[:find ?e :where [?e ?a "same"]]]]
      (let [reader (cold/restore-db snapshot)
            expr (d/q {:query query :args [(:db reader)] :limit 2 :sync? false})]
        (is (= 2 (count (set (:value (<! (cold/run expr)))))))
        (is (seq @(:reads reader)))))))

(deftest-async named-source-literal-validation
  (let [db (graph)
        reader (cold/restore-db (cold/snapshot-db! db))]
    (doseq [eid [nil -1 0]]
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
        prefix #(dbi/datoms (view %) :eavt [1 :tags] {:sync? false :limit 1})
        expected (vec (dbi/datoms (view db) :eavt [1 :tags]))]
    (is (= ["c"] (mapv :v expected)))
    (is (= expected (dbi/datoms (view db) :eavt [1 :tags] {:sync? true :limit 1})))
    (is (= {:inline? false :value expected} (<! (cold/run (prefix (:db reader))))))
    (is (= {:tags ["c"]} (:value (<! (cold/run (d/pull (view (:db reader))
                                                       {:selector '[(limit :tags 1)] :eid 1 :sync? false})))))))
  (let [reader (cold/restore-db (cold/snapshot-db! (fixture)))
        seen (atom 0)
        hidden (d/filter (:db reader) (fn [_ _] (swap! seen inc) false))
        check! #(when (= 3 @seen) (throw (ex-info "stop" {:error ::stop})))
        expr (dbi/datoms hidden :aevt [:name] {:sync? false :limit 1 :check! check!})]
    (is (= ::stop (-> (<! (cold/run expr)) :error ex-data :error)))
    (is (= 3 @seen)))
  (let [reader (cold/restore-db (cold/snapshot-db! (graph)))
        view (d/filter (d/history (:db reader)) (constantly true))
        expr (d/pull view {:selector [:name] :eid 1 :sync? false})]
    (is (= :query/unsupported-async (-> (<! (cold/run expr)) :error ex-data :error)))
    (is (empty? @(:reads reader)))))

(deftest-async database-functions
  (let [db (d/db-with (graph) [{:db/id 1 :enabled false :no-match 42}])
        snapshot (cold/snapshot-db! db)]
    (doseq [[query expected]
            [['[:find ?e ?v :where [?e :name _] [(get-else $ ?e :code false) ?v]]
              #{[1 "A"] [2 "B"] [3 "C"] [4 false] [5 false]}]
             ['[:find ?e ?a ?v :where [?e :name _] [(get-some $ ?e :enabled :code) [?a ?v]]]
              #{[1 :enabled false] [2 :code "B"] [3 :code "C"]}]
             ['[:find ?e :where [?e :name _] [(missing? $ ?e :enabled)]]
              #{[2] [3] [4] [5]}]
             ['[:find ?e :where [?e :name _] [(get-else $ ?e :code "D") ?v] [(= ?v "D")]]
              #{[4] [5]}]
             ['[:find ?e ?v :where [?e :name ?v] [(get-else $ ?e :code "Dana") ?v]]
              #{[4 "Dana"]}]
             ['[:find ?e ?v :where [?e :name ?n] [(get-else $ ?e :code ?n) ?v]]
              #{[1 "A"] [2 "B"] [3 "C"] [4 "Dana"] [5 "Ellie"]}]
             ['[:find ?v :where [(get-else $ [:code "Z"] :name false) ?v]] #{[false]}]
             ['[:find ?v :where [(get-else $ [:code "A"] :no-match 0) ?v]] #{[42]}]
             ['[:find ?v :where [(get-else $ 1 :enabled true) ?v]] #{[false]}]
             ['[:find ?e ?v :where [?e :part ?p] [?p :name _] [(get-else $ ?p :code false) ?v]]
              #{[1 false] [4 false]}]
             ['[:find ?e :where [?e :name ?v] [(missing? $ ?v :code)]]
              #{[1] [2] [3] [4] [5]}]]]
      (testing (pr-str query)
        (let [reader (cold/restore-db snapshot)
              run #(d/q {:query query :args [%] :sync? false})]
          (is (= expected (d/q query db)))
          (is (= {:value expected :inline? true} (<! (cold/run (run db)))))
          (is (= {:value expected :inline? false} (<! (cold/run (run (:db reader)))))))))
    (let [reader (cold/restore-db snapshot)
          expr (d/q {:query '[:find ?v :in $ ?e :where [(get-else $ ?e :name false) ?v]]
                     :args [(:db reader) [:code "B"]] :sync? false})]
      (is (= #{["Beth"]} (:value (<! (cold/run expr))))))))

(deftest-async database-function-sources-and-counts
  (let [left (cold/restore-db (cold/snapshot-db! (graph)))
        right (cold/restore-db (cold/snapshot-db! (fixture)))
        expr (d/q {:query '[:find ?e ?v :in $ $b :where [?e :name _]
                            [(missing? $ ?e :code)] [(get-else $b ?e :enabled true) ?v]]
                   :args [(:db left) (:db right)] :count-fns? true :sync? false})
        result (:value (<! (cold/run expr)))]
    (is (= #{[4 false] [5 true]} result))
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
                                  :args [(:db (cold/restore-db snapshot)) [1 2 3 4 5]] :sync? false})))]
    (is (= :function-production (-> (<! limited) :error ex-data :operator)))
    (is (true? (-> (<! (cold/run (expr reader {:cancel cancel}))) :error ex-data :datahike/canceled)))
    (let [reader (cold/restore-db snapshot)]
      (is (= :query/where
             (-> (<! (cold/run (expr reader {:query '[:find ?v :where [(get-else $ 1 :code nil) ?v]]})))
                 :error ex-data :error)))
      (doseq [query ['[:find ?e :where [?e :name _] [(missing? $ ?e :_friend)]]
                     '[:find ?v :where [(get-else $ :person/alice :name "none") ?v]]
                     '[:find ?e :where [?e :name ?attr] [(get-some $ ?e ?attr) ?v]]]]
        (is (= :query/unsupported-async
               (-> (<! (cold/run (expr reader {:query query}))) :error ex-data :error))))
      (is (empty? @(:reads reader))))))

(deftest-async undeclared-function-attributes
  (doseq [refs? [true false]]
    (let [db (-> (db/empty-db nil {:attribute-refs? refs? :schema-flexibility :write})
                 (d/db-with [{:db/ident :name :db/valueType :db.type/string
                              :db/cardinality :db.cardinality/one}])
                 (d/db-with [{:db/id 10000 :name "Alice"}]))
          snapshot (cold/snapshot-db! db)]
      (doseq [[query expected]
              [['[:find ?v :where [(get-else $ 10000 :absent false) ?v]] #{[false]}]
               ['[:find ?a ?v :where [(get-some $ 10000 :absent :name) [?a ?v]]] #{[:name "Alice"]}]
               ['[:find ?e :where [?e :name _] [(missing? $ ?e :absent)]] #{[10000]}]]]
        (let [reader (cold/restore-db snapshot)
              expr (d/q {:query query :args [(:db reader)] :sync? false})]
          (is (= expected (d/q query db)))
          (is (= expected (:value (<! (cold/run expr))))))))))

(deftest-async dependent-scans
  (let [db (graph)
        snapshot (cold/snapshot-db! db)]
    (doseq [[query expected]
            [['[:find ?e ?n :where [?e :name _] [(get-else $ ?e :part 999) ?p] [?p :name ?n]]
              #{[1 "Dana"] [4 "Ellie"]}]
             ['[:find ?e ?p ?n :where [?e :name _] [(get-else $ ?e :part [:code "B"]) ?p] [?p :name ?n]]
              #{[1 4 "Dana"] [4 5 "Ellie"] [2 [:code "B"] "Beth"] [3 [:code "B"] "Beth"] [5 [:code "B"] "Beth"]}]
             ['[:find ?e ?n :where [?e :name _] [(get-else $ ?e :part [:code "missing"]) ?p] [?p :name ?n]]
              #{[1 "Dana"] [4 "Ellie"]}]]]
      (testing (pr-str query)
        (let [reader (cold/restore-db snapshot)
              run #(d/q {:query query :args [%] :sync? false})]
          (is (= expected (d/q query db)))
          (is (= {:value expected :inline? true} (<! (cold/run (run db)))))
          (is (= {:value expected :inline? false} (<! (cold/run (run (:db reader)))))))))))

(deftest-async bound-source-local-keys
  (let [left (graph)
        right (d/db-with (db/empty-db {:code {:db/unique :db.unique/identity}})
                         [{:db/id 2 :name "Ada-2" :code "A"}])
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

(deftest-async scoped-plans
  (let [db (graph)
        snapshot (cold/snapshot-db! db)]
    (doseq [[query expected]
            [['[:find ?e :where (or [?e :code "A"] [?e :code "B"])] #{[1] [2]}]
             ['[:find ?e :where [?e :name _] (not [?e :code _])] #{[4] [5]}]
             ['[:find ?e :where [?e :name _] (not-join [?e] [?e :code ?x] [?other :name "absent"])]
              #{[1] [2] [3] [4] [5]}]
             ['[:find ?e :where [?e :name _] (or-join [?e] [?e :code ?x] [?e :part ?p])]
              #{[1] [2] [3] [4]}]
             ['[:find ?e :where (or (and [?e :name _] (not [?e :code _])) [?e :code "B"])] #{[2] [4] [5]}]
             ['[:find ?e :where [?e :name _] (not (or [?e :code "B"] [?e :code "A"]))] #{[3] [4] [5]}]
             ['[:find ?e :where [?e :name _] (not [?e :friend [:code "A"]])] #{[1] [3] [4] [5]}]
             ['[:find ?e :where [?e :name _] (or [?e :friend [:code "B"]] [?e :code "C"])] #{[1] [3]}]
             ['[:find ?e :where [?e :name _] (not-join [?e] [?e :friend ?f] [(missing? $ ?f :part)])]
              #{[2] [3] [4] [5]}]
             ['[:find ?e :where [?e :name _]
                (or-join [?e] (and [(get-else $ ?e :code "D") ?c] [(= ?c "D")]) [?e :code "B"])]
              #{[2] [4] [5]}]]]
      (testing (pr-str query)
        (let [reader (cold/restore-db snapshot)
              run #(d/q {:query query :args [%] :sync? false})]
          (is (= expected (d/q query db)))
          (is (= {:value expected :inline? true} (<! (cold/run (run db)))))
          (is (= {:value expected :inline? false} (<! (cold/run (run (:db reader)))))))))))

(deftest-async portable-comparisons-and-deadlines
  (let [db (d/db-with (db/empty-db {:flag {:db/index true} :name {:db/index true}})
                      [{:db/id 1 :flag false :name "A"} {:db/id 2 :flag true :name "B"}])
        snapshot (cold/snapshot-db! db)]
    (doseq [[query expected]
            [['[:find ?x ?y :where [?x :name ?a] [?y :name ?b] [(< ?a ?b)]] #{[1 2]}]
             ['[:find ?x ?y :where [?x :flag ?a] [?y :flag ?b] [(> ?a ?b)]] #{[2 1]}]
             ['[:find ?x :where [?x :flag ?v] [(<= ?v false)] [(<= ?v true)]] #{[1]}]
             ['[:find ?x :where [?x :name ?v] [(>= ?v "B")] [(>= ?v "A")]] #{[2]}]]]
      (let [reader (cold/restore-db snapshot)]
        (is (= expected (d/q query db)))
        (is (= expected (:value (<! (cold/run (d/q {:query query :args [(:db reader)] :sync? false}))))))))
    (let [request {:query names-query :args [db] :timeout 0}]
      (is (= :datahike/query-timeout
             (try (d/q request) (catch :default e (:type (ex-data e))))))
      (is (= :datahike/query-timeout
             (-> (<! (cold/run (d/q (assoc request :sync? false)))) :error ex-data :type)))
      (is (= #{[1] [2]} (d/q names-query db))))))

(deftest-async portable-functions
  (let [db (graph)
        snapshot (cold/snapshot-db! db)]
    (doseq [[query expected]
            [['[:find ?x :where [?e :name "Beth"] [(inc ?e) ?x]] #{[3]}]
             ['[:find ?x :where [?e :name ?name] [(clojure.string/upper-case ?name) ?x]
                [(clojure.string/starts-with? ?x "B")]] #{["BETH"]}]
             ['[:find ?x :where [?e :code "B"] [(vector ?e 0) ?pair] [(first ?pair) ?x]] #{[2]}]
             ['[:find ?x :where [?e :name "Ada"] [(hash-map :key ?e) ?obj] [(get ?obj :key) ?x]] #{[1]}]
             ['[:find ?x :where [?e :code "B"] [(clojure.core/inc ?e) ?x]] #{[3]}]
             ['[:find ?x :where [?e :name "Dana"] [(clojure.math/sqrt ?e) ?x]] #{[2]}]]]
      (testing (pr-str query)
        (let [run #(d/q {:query query :args [%] :sync? false})]
          (is (= expected (d/q query db)))
          (is (= {:value expected :inline? true} (<! (cold/run (run db)))))
          (is (= {:value expected :inline? false} (<! (cold/run (run (:db (cold/restore-db snapshot))))))))))
    (is (= :query/where (try (d/q '[:find ?x :where [(get $ :config) ?x]] db)
                             (catch :default e (:error (ex-data e))))))))
