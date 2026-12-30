(ns benchmark.read-cost
  "Opt-in CLJS measurements. The only instrumented code is in the harness."
  (:require [clojure.core.async :as a :refer [<! go]]
            [datahike.api :as d]
            [datahike.db :as db]
            [datahike.index.interface :as di]
            [datahike.index.persistent-set :as pss]
            [datahike.query :as q]
            [datahike.query.resource :as resource]
            [datahike.test.cold-index :as cold]
            [datahike.test.read-parity :as parity]
            [datahike.writing :as writing]
            [konserve.protocols :as kp]
            [taoensso.trove :as trove]))

(defn check [x]
  (if (instance? js/Error x) (throw x) x))

(defn- ensure! [ok message]
  (when-not ok (throw (js/Error. message))))

(defn- targets [n]
  (mapv #(+ 10 (quot (* % (- n 9)) 64)) (range 64)))

(defn- friends [n i]
  (cond (<= i 8) [(inc (mod i 8))]
        (= 9 i) (targets n)
        :else [i]))

(defn- fixture [n]
  (let [start (db/empty-db {:code {:db/unique :db.unique/identity}
                            :friend {:db/valueType :db.type/ref
                                     :db/cardinality :db.cardinality/many}}
                           {:keep-history? true})
        tx #(js/Date. (+ 1700000000000 (* 1000 %)))
        first-db (parity/tx-at start (tx 0)
                               (mapv (fn [i]
                                       {:db/id i :name (str "person-" i) :code (str "C" i)
                                        :friend (friends n i)})
                                     (range 1 (inc n))))
        db (reduce (fn [db j]
                     (parity/tx-at db (tx j)
                                   (mapv #(vector :db/add % :name (str "changed-" j "-" %))
                                         (range 1 65))))
                   first-db (range 1 9))]
    [db (tx 4)]))

(defn- query [form & inputs]
  (fn [db sync?] (d/q {:query form :args (into [db] inputs) :sync? sync?})))

(defn- tabled [walk]
  ;; Dynamic bindings must cover the invocation of the CPS expression.
  (fn [db sync?]
    (if sync?
      (binding [q/*disable-planner* true] (walk db true))
      (fn [ok fail]
        (binding [q/*disable-planner* true] ((walk db false) ok fail))))))

(defn- cases [n cutoff]
  (let [scan '[:find ?e :where [?e :name _]]
        walk (query '[:find ?e :in $ % :where (reach 1 ?e)] parity/reach-rules)
        wide (query '[:find ?e :in $ % :where (reach 9 ?e)] parity/reach-rules)
        ids (mapv #(inc (mod (* % 61) n)) (range 64))]
    (into [[:point (query '[:find ?v :where [1 :name ?v]]) 1]
           [:lookup (query '[:find ?v :where [[:code "C1"] :name ?v]]) 1]
           [:first (fn [db sync?] (d/q {:query scan :args [db] :limit 1 :sync? sync?})) 1]
           [:scan (query scan) n]
           [:selective (query '[:find ?n :where [?e :code "C1"] [?e :name ?n]]) 1]
           [:join (query '[:find ?e ?n :where [?e :friend ?x] [?x :name ?n]]) (+ 63 n)]
           [:pull64 (fn [db sync?] (d/pull-many db {:selector [:name] :eids ids :sync? sync?})) 64]
           [:history (fn [db sync?] ((query '[:find ?v :where [1 :name ?v]]) (d/as-of db cutoff) sync?)) 1]
           [:reach walk 8]
           [:tabled (tabled walk) 8]
           [:wide wide 64]
           [:wide-tabled (tabled wide) 64]]
          (for [width [2 4 8 16 32 64]
                spread? [false true]
                :let [keys (mapv #(inc (if spread? (quot (* % n) width) %)) (range width))]]
            [(keyword (str (if spread? "spread" "cluster") width))
             (query '[:find ?e ?name :in $ [?e ...] :where [?e :name ?name]] keys)
             width]))))

(defn- matches? [n k expected value]
  (if (= :first k)
    (and (= 1 (count value)) (= 1 (count (first value))) (<= 1 (ffirst value) n))
    (= expected value)))

(defn- observe [store calls]
  ;; The Node file store can block. Require the same asynchronous channel
  ;; contract on both hosts and count only page requests reaching Konserve.
  (reify
    kp/PLockFreeStore
    (-lock-free? [_] true)
    kp/PEDNKeyValueStore
    (-get-in [_ [address :as path] missing opts]
      (ensure! (false? (:sync? opts)) "async only")
      (let [out (a/promise-chan)
            pending (inc (:pending @calls))]
        (vswap! calls #(-> % (update :pages conj address) (assoc :pending pending)
                           (update :peak max pending)))
        (a/take! (kp/-get-in store path missing opts)
                 (fn [v]
                   (vswap! calls update :pending dec)
                   (if (nil? v) (a/close! out) (a/put! out v))))
        out))))

(defn- reopen [{:keys [basis roots]} store calls capacity]
  (let [storage (pss/create-storage (observe store calls) {:store-cache-size capacity})]
    (db/new-snapshot
     (reduce-kv (fn [db k root] (assoc db k (cold/restore-root root storage))) basis roots))))

(defn- now [] (.now js/performance))

(defn- measure [f source direct? heap]
  (let [out (a/promise-chan)
        start-heap (heap)
        high (volatile! start-heap)
        start (now)
        last-tick (volatile! start)
        gap (volatile! 0)
        returned (volatile! nil)
        tick (fn []
               (let [t (now)]
                 (vswap! gap max (- t @last-tick))
                 (vreset! last-tick t)
                 (vswap! high max (heap))))
        timer (js/setInterval tick 4)
        done (fn [value]
               (let [end (now)]
                 (js/clearInterval timer)
                 (tick)
                 (a/put! out {:value value :ms (- end start)
                              :inline (nil? @returned)
                              :call (- (or @returned end) start)
                              :gap @gap :heap (- @high start-heap)})))]
    (try
      (binding [q/*query-result-cache?* false]
        (if direct? (done (f source true)) ((f source false) done done)))
      (vreset! returned (now))
      (catch :default e (done e)))
    out))

(defn- profile [f db expected n k]
  ;; A separate inline run records the largest individual guarded builder.
  ;; Keep all probes out of the timed path and out of production dispatch.
  (let [accounts (volatile! [])
        sizes (volatile! {})
        account resource/account
        check-size resource/check-size!
        record! #(vswap! sizes update %1 (fnil max 0) %2)
        result (volatile! ::pending)]
    (binding [resource/*max-intermediate-slots* resource/max-slots]
      (with-redefs [resource/account (fn [op]
                                       (let [a (account op)]
                                         (vswap! accounts conj a)
                                         a))
                    resource/check-size! (fn [op n] (record! op n) (check-size op n))]
        ((f db false) #(vreset! result %) #(vreset! result %))))
    (ensure! (matches? n k expected (check @result)) "profile did not settle inline with the expected value")
    (doseq [{:keys [operator retained]} @accounts] (record! operator @retained))
    @sizes))

(defn- report! [x]
  (js/console.log (str "READCOST " (js/JSON.stringify (clj->js x)))))

(defn- rotate [xs i]
  (let [i (mod i (count xs))] (concat (drop i xs) (take i xs))))

(defn- exercise! [db workloads snapshot store sizes heap n]
  (go
    (try
      (let [specs (mapv (fn [[k f rows]]
                          (let [expected (binding [q/*query-result-cache?* false] (f db true))]
                            (ensure! (= rows (count expected)) (str k " direct cardinality"))
                            (ensure! (case k
                                       (:point :lookup :selective) (= expected #{["changed-8-1"]})
                                       :history (= expected #{["changed-4-1"]})
                                       (:reach :tabled) (= expected (set (map vector (range 1 9))))
                                       (:wide :wide-tabled) (= expected (set (map vector (targets n))))
                                       true) (str k " wrong direct answer"))
                            [k f expected])) workloads)
            modes [:direct :resident :cold :tiny]]
        (doseq [i (range -1 5)
                [k f expected] (rotate specs i)
                mode (rotate modes i)]
          (let [empty-calls {:pages [] :pending 0 :peak 0}
                calls (volatile! empty-calls)
                capacity (case mode :cold 1000 :tiny 1 nil)
                source (if capacity (reopen snapshot store calls capacity) db)]
            (doseq [pass (case mode :cold [:cold :repeat] :tiny [:tiny :tiny-repeat] [mode])]
              (vreset! calls empty-calls)
              (<! (a/timeout 0))
              (let [sample (<! (measure f source (= mode :direct) heap))
                    value (check (:value sample))
                    {:keys [pages peak pending]} @calls
                    bytes (reduce + 0 (map sizes pages))]
                (ensure! (and (matches? n k expected value) (zero? pending)
                              (= (empty? pages) (:inline sample))
                              (if capacity (or (not= pass mode) (pos? bytes)) (empty? pages)))
                         (str "read mismatch " [n i k pass (count value) (count pages) (:inline sample)]))
                (when (>= i 0)
                  (report! (assoc (dissoc sample :value) :n n :case k :mode pass :i i :rows (count value)
                                  :reads (count pages) :distinct (count (set pages)) :bytes bytes :peak peak)))))))
        (doseq [[k f expected] specs]
          (let [sizes (profile f db expected n k)]
            (when-let [op (get {:scan :pattern-scan-output :tabled :recursive-rule :reach :recursive-rule
                                :wide-tabled :recursive-rule :wide :recursive-rule} k)]
              (ensure! (pos? (get sizes op 0)) (str "missing profile for " op)))
            (report! {:case k :n n :slots sizes})))
        :ok)
      (catch :default e e))))

(defn run-bench! [{:keys [open close delete size heap]}]
  (trove/set-log-fn! nil)
  (go
    (try
      (doseq [n [512 4096]]
        (let [id (random-uuid)
              attach #(di/add-konserve-handlers {:index :datahike.index/persistent-set
                                                 :store-cache-size 1000 :store {:id id}} %)
              [db cutoff] (fixture n)]
          (try
            (let [writer (attach (check (<! (open id))))
                  [snapshot addresses]
                  (try
                    (let [storage (:storage writer)
                          snap (cold/snapshot-db! db #(cold/store-root! % storage))
                          keys (mapv first @(:pending-writes storage))]
                      (check (<! (writing/flush-pending-nodes! writer false)))
                      [snap keys])
                    (finally (<! (close writer))))
                  store (attach (check (<! (open id))))]
              (try
                (let [sizes (loop [xs addresses out {}]
                              (if-let [addr (first xs)]
                                (let [bytes (check (<! (size store id addr)))]
                                  (ensure! (pos? bytes) "missing serialized page")
                                  (recur (next xs) (assoc out addr bytes)))
                                out))]
                  (check (<! (exercise! db (cases n cutoff) snapshot store sizes heap n))))
                (finally (<! (close store)))))
            (finally (when delete (check (<! (delete id))))))))
      :ok
      (catch :default e e))))
