(ns benchmark.tail-replay
  "PROTOTYPE test (not for merge): a store written through the commit tail must read
   back, cold, as the same database as a plain copy-on-write store given the same
   transactions — head, reconnects, and historical commits."
  (:require [benchmark.commit-anatomy :as m]
            [datahike.api :as d]
            [datahike.datom :as dd]
            [datahike.tail :as tail]
            [datahike.versioning :as dv]
            [konserve.core :as k]
            [konserve.impl.defaults :as kd]
            [clojure.java.io :as io])
  (:import [java.util Random UUID]
           [org.replikativ.persistent_sorted_set PersistentSortedSet]))

(defn store-cfg [label]
  {:backend :file :path (str m/root "/" label) :id (UUID/randomUUID)
   :config {:encoding {:compressor {:type :zstd}}}})

(defn make-tail [label]
  (m/make label {:store (store-cfg label)
                 :fuse-index-roots? true
                 :index-config {:diff-buf-size 1000000}}))

(defn make-ref [label]
  (m/make label {:store (store-cfg label)}))

(defn norm [db idx]
  (mapv (fn [x] [(.-e x) (.-a x) (if (= :db/txInstant (.-a x)) :inst (.-v x))
                 (dd/datom-tx x) (dd/datom-added x)])
        (d/datoms db idx)))

(defn same-db?
  "Full comparison: every index, current and history. Returns nil or a description."
  [a b]
  (some (fn [[nm f]]
          (let [x (f a) y (f b)]
            (when (not= x y)
              {:differs nm :count-a (count x) :count-b (count y)
               :first (first (remove nil? (map (fn [p q] (when (not= p q) [p q])) x y)))})))
        [[:eavt #(norm % :eavt)] [:aevt #(norm % :aevt)] [:avet #(norm % :avet)]
         [:h-eavt #(norm (d/history %) :eavt)] [:h-aevt #(norm (d/history %) :aevt)]
         [:h-avet #(norm (d/history %) :avet)]]))

(defn quick-same?
  "Cheap comparison for every commit: counts, point lookups and seeks around `ids`."
  [a b ids]
  (let [probe (fn [db]
                [(count (d/datoms db :eavt))
                 (mapv #(d/q '[:find (pull ?e [:e/id :e/name :e/n :e/score :e/tag]) . :in $ ?id :where [?e :e/id ?id]] db %) ids)
                 (mapv (fn [id] (mapv (fn [x] [(.-e x) (.-a x) (.-v x)])
                                      (take 5 (d/seek-datoms db :avet :e/id id))))
                       ids)
                 (d/q '[:find (count ?e) . :where [?e :e/tag "tag-3"]] db)])]
    (when (not= (probe a) (probe b)) {:differs :quick :ids ids})))

(defn workload [n-entities]
  (let [r (Random. 99) next-id (atom n-entities)]
    (concat
     (repeatedly 250 #(vector (m/update-datom r n-entities)))
     (repeatedly 150 #(vector (m/new-entity r (first (swap-vals! next-id inc)))))
     (repeatedly 60 #(vector [:db/retractEntity [:e/id (+ 1000 (.nextInt r 30000))]]))
     (repeatedly 100 #(vec (repeatedly 5 (fn [] (m/update-datom r n-entities)))))
     (repeatedly 40 #(mapv (fn [_] (m/new-entity r (first (swap-vals! next-id inc)))) (range 20))))))

(defn tx-ids [tx]
  (vec (distinct (keep (fn [op] (cond (map? op) (:e/id op)
                                      (and (vector? op) (vector? (second op))) (second (second op))))
                       tx))))

(defn run
  "Returns {:commits n :failures [...] :bytes-tail .. :bytes-ref ..}. `every` = checkpoint interval."
  [every n-entities & [{:keys [limit full-every reconnect-every txs-fn] :or {full-every 50 reconnect-every 120}}]]
  (reset! tail/checkpoint-every nil)
  (tail/reset-state!)
  (let [ht (atom (make-tail "replay-tail"))
        hr (make-ref "replay-ref")
        failures (atom []) cids (atom [])
        wlog (atom []) rlog (atom [])]
    (try
      (m/seed! @ht n-entities 2000)
      (m/seed! hr n-entities 2000)
      (reset! tail/checkpoint-every every)
      (m/hook! @ht wlog) (m/hook! hr rlog)
      (let [txs (cond->> (if txs-fn (txs-fn n-entities) (workload n-entities)) limit (take limit))
            flen (fn [h ks] (reduce + 0 (map #(.length (io/file (:path h) (kd/key->store-key %))) (distinct ks))))
            totals (atom {:tail 0 :ref 0 :tail-objs 0 :ref-objs 0 :tail-records 0})]
        (doseq [[i tx] (map-indexed vector txs)]
          (reset! wlog []) (reset! rlog [])
          (let [ra (try (d/transact (:conn @ht) tx) (catch Exception e e))
                rb (try (d/transact (:conn hr) tx) (catch Exception e e))]
           (if (or (instance? Exception ra) (instance? Exception rb))
            ;; a transaction the database rejects (e.g. a lookup ref to a retracted entity)
            ;; must be rejected by both; nothing was committed
            (when-not (and (instance? Exception ra) (instance? Exception rb))
              (swap! failures conj {:commit i :phase :rejected-by-one}))
           (let [
                ca (get-in ra [:db-after :meta :datahike/commit-id])
                cb (get-in rb [:db-after :meta :datahike/commit-id])
                store (:store @(:conn @ht))]
            (swap! cids conj [ca cb])
            (swap! totals (fn [t] (-> t
                                      (update :tail + (flen @ht @wlog)) (update :ref + (flen hr @rlog))
                                      (update :tail-objs + (count (distinct @wlog)))
                                      (update :ref-objs + (count (distinct @rlog)))
                                      (update :tail-records + (flen @ht (filter #(or (= :db %) (= ca %)) @wlog))))))
            ;; cold view of the head: the stored record, decoded and restored
            (let [cold (dv/commit-as-db store ca)
                  refdb @(:conn hr)]
              (when-let [f (quick-same? cold refdb (take 3 (concat (tx-ids tx) [5 17 39999])))]
                (swap! failures conj (assoc f :commit i :phase :cold-head)))
              (when (zero? (mod (inc i) full-every))
                (when-let [f (same-db? cold refdb)]
                  (swap! failures conj (assoc f :commit i :phase :cold-head-full)))))
            ;; writer restart: the next commit continues from a tail head
            (when (zero? (mod (inc i) reconnect-every))
              (d/release (:conn @ht))
              (tail/reset-state!)
              (swap! ht assoc :conn (d/connect (:cfg @ht)))
              (m/hook! @ht wlog)
              (when-let [f (same-db? @(:conn @ht) @(:conn hr))]
                (swap! failures conj (assoc f :commit i :phase :reconnect))))))))
        ;; historical commits, sampled
        (let [store (:store @(:conn @ht)) rstore (:store @(:conn hr))
              r (Random. 5)]
          (doseq [j (distinct (repeatedly 12 #(.nextInt r (count @cids))))]
            (let [[ca cb] (nth @cids j)]
              (when-let [f (same-db? (dv/commit-as-db store ca) (dv/commit-as-db rstore cb))]
                (swap! failures conj (assoc f :commit j :phase :historical))))))
        (let [n (count txs) t @totals]
          {:commits n :failures @failures
           :tail-kb-per-commit (/ (:tail t) 1024.0 n) :ref-kb-per-commit (/ (:ref t) 1024.0 n)
           :tail-objs-per-commit (double (/ (:tail-objs t) n)) :ref-objs-per-commit (double (/ (:ref-objs t) n))
           :tail-record-kb-per-commit (/ (:tail-records t) 1024.0 n)}))
      (finally
        (reset! tail/checkpoint-every nil)
        (try (d/release (:conn @ht)) (catch Throwable _))
        (try (d/release (:conn hr)) (catch Throwable _))
        (m/del-tree! (io/file (:path @ht)))
        (m/del-tree! (io/file (:path hr)))))))


(defn branch-test
  "Fork a branch off a head that sits mid-tail, write to both sides, and compare each
   side with the same history on a plain store."
  [every n-entities]
  (reset! tail/checkpoint-every nil)
  (tail/reset-state!)
  (let [ht (make-tail "branch-tail") hr (make-ref "branch-ref")
        failures (atom [])
        r (Random. 3)
        check (fn [phase a b] (when-let [f (same-db? a b)] (swap! failures conj (assoc f :phase phase))))]
    (try
      (m/seed! ht n-entities 2000) (m/seed! hr n-entities 2000)
      (reset! tail/checkpoint-every every)
      (let [both (fn [ca cb tx] (d/transact ca tx) (d/transact cb tx))]
        (dotimes [_ (+ every 7)] (both (:conn ht) (:conn hr) [(m/update-datom r n-entities)]))
        (dv/branch! (:conn ht) :db :b1)
        (dv/branch! (:conn hr) :db :b1)
        (let [bt (d/connect (assoc (:cfg ht) :branch :b1))
              br (d/connect (assoc (:cfg hr) :branch :b1))]
          (try
            (check :branch-at-fork @bt @br)
            (dotimes [i 30]
              (both bt br [(m/new-entity r (+ n-entities i))])
              (both (:conn ht) (:conn hr) [(m/update-datom r n-entities)]))
            (check :branch-after-writes @bt @br)
            (check :main-after-writes @(:conn ht) @(:conn hr))
            ;; cold: reconnect both sides
            (d/release bt) (d/release (:conn ht)) (tail/reset-state!)
            (let [bt2 (d/connect (assoc (:cfg ht) :branch :b1))
                  mt2 (d/connect (:cfg ht))]
              (try
                (check :branch-cold @bt2 @br)
                (check :main-cold @mt2 @(:conn hr))
                (finally (d/release bt2) (d/release mt2))))
            (finally (try (d/release br) (catch Throwable _))))))
      {:failures @failures}
      (finally
        (reset! tail/checkpoint-every nil)
        (try (d/release (:conn hr)) (catch Throwable _))
        (m/del-tree! (io/file (:path ht)))
        (m/del-tree! (io/file (:path hr)))))))


(defn updates-only [n]
  (fn [n-entities]
    (let [r (Random. 123)] (vec (repeatedly n #(vector (m/update-datom r n-entities)))))))


(defn skewed-updates
  "90% of updates hit the first 2% of entities."
  [n]
  (fn [n-entities]
    (let [r (Random. 321) hot (max 1 (quot n-entities 50))]
      (vec (repeatedly n #(vector (m/update-datom r (if (< (.nextInt r 10) 9) hot n-entities))))))))

(declare follower-metrics cold-metrics)

(defn measure
  "Long measurement run: bytes per commit in windows, sparse correctness checks.
   opts: :every checkpoint interval, :budgets [root below], :txs-fn, :window, :check-every."
  [label n-entities {:keys [every budgets txs-fn window check-every]
                     :or {budgets [0 0] window 250 check-every 100}}]
  (reset! tail/checkpoint-every nil)
  (tail/reset-state!)
  (let [ht (make-tail (str label "-tail")) hr (make-ref (str label "-ref"))
        failures (atom []) wlog (atom []) rlog (atom []) ref-bytes (atom 0) rows (atom [])]
    (try
      (m/seed! ht n-entities 2000) (m/seed! hr n-entities 2000)
      (reset! tail/checkpoint-budgets budgets)
      (reset! tail/checkpoint-every every)
      (m/hook! ht wlog) (m/hook! hr rlog)
      (let [flen (fn [kk] (.length (io/file (:path ht) (kd/key->store-key kk))))
            rflen (fn [kk] (.length (io/file (:path hr) (kd/key->store-key kk))))
            store (:store @(:conn ht))]
        (doseq [[i tx] (map-indexed vector (txs-fn n-entities))]
          (reset! wlog []) (reset! rlog [])
          (let [ra (d/transact (:conn ht) tx)
                _ (d/transact (:conn hr) tx)
                _ (swap! ref-bytes + (reduce + 0 (map rflen (distinct @rlog))))
                ca (get-in ra [:db-after :meta :datahike/commit-id])
                ws (distinct @wlog)
                rec? #(or (= :db %) (= ca %))]
            (swap! rows conj {:bytes (reduce + 0 (map flen ws)) :objs (count ws)
                              :rec-bytes (reduce + 0 (map flen (filter rec? ws)))})
            (when (zero? (mod (inc i) check-every))
              (when-let [f (quick-same? (dv/commit-as-db store ca) @(:conn hr) [5 17 (dec n-entities)])]
                (swap! failures conj (assoc f :commit i))))))
        (when-let [f (same-db? (dv/commit-as-db store (get-in @(:conn ht) [:meta :datahike/commit-id]))
                               @(:conn hr))]
          (swap! failures conj (assoc f :phase :final-full)))
        (let [fol-t (follower-metrics (:conn ht) 7)
              fol-r (follower-metrics (:conn hr) 7)
              head-bytes (flen :db)
              _ (do (d/release (:conn ht)) (d/release (:conn hr)) (tail/reset-state!))
              cold-t (cold-metrics (:cfg ht) n-entities 5)
              cold-r (cold-metrics (:cfg hr) n-entities 5)]
          (swap! rows vary-meta assoc :read {:follower-scan-ms {:tail fol-t :plain fol-r}
                                             :head-record-bytes head-bytes
                                             :cold {:tail cold-t :plain cold-r}}))
        {:label label :every every :budgets budgets :failures @failures
         :plain-kb (/ @ref-bytes 1024.0 (max 1 (count @rows)))
         :read (:read (meta @rows))
         :windows (vec (for [part (partition-all window @rows)]
                         (let [n (count part)]
                           {:kb (/ (reduce + (map :bytes part)) 1024.0 n)
                            :rec-kb (/ (reduce + (map :rec-bytes part)) 1024.0 n)
                            :objs (double (/ (reduce + (map :objs part)) n))})))})
      (finally
        (reset! tail/checkpoint-every nil)
        (reset! tail/checkpoint-budgets [0 0])
        (try (d/release (:conn ht)) (catch Throwable _))
        (try (d/release (:conn hr)) (catch Throwable _))
        (m/del-tree! (io/file (:path ht)))
        (m/del-tree! (io/file (:path hr)))))))

(defn failed-commit-test
  "A commit whose writes fail must leave a store that later commits and cold readers
   handle like a plain store that never saw the failed transaction.
   `fail-at`: how many storage write calls of the failing commit succeed before the
   injected error (0 = nothing written)."
  [tail? every n-entities fail-at]
  (reset! tail/checkpoint-every nil)
  (tail/reset-state!)
  (let [ht ((if tail? make-tail make-ref) "fail-a") hr (make-ref "fail-ref")
        failures (atom []) notes (atom [])
        r (Random. 17)
        check (fn [phase a b] (when-let [f (same-db? a b)] (swap! failures conj (assoc f :phase phase))))
        tx! (fn [] [(m/update-datom r n-entities)])]
    (try
      (m/seed! ht n-entities 2000) (m/seed! hr n-entities 2000)
      (when tail? (reset! tail/checkpoint-every every))
      (dotimes [_ (+ every 5)] (let [tx (tx!)] (d/transact (:conn ht) tx) (d/transact (:conn hr) tx)))
      ;; the failing commit: an insert plus an update, so it is not trivially empty
      (let [bad [(m/new-entity r (+ n-entities 1)) (m/update-datom r n-entities)]
            calls (atom 0)
            real-multi k/multi-assoc real-assoc k/assoc
            gate (fn [real] (fn [& args]
                              (if (>= (swap! calls inc) (inc fail-at))
                                (throw (ex-info "injected storage failure" {:injected true}))
                                (apply real args))))
            res (with-redefs [k/multi-assoc (gate real-multi) k/assoc (gate real-assoc)]
                  (try (d/transact (:conn ht) bad) :committed
                       (catch Throwable e (or (:injected (ex-data e)) (ex-message e)))))]
        (swap! notes conj {:failing-commit res :write-calls @calls}))
      ;; carry on, on the same connection if it still works, else reconnect
      (let [conn (try (d/transact (:conn ht) (tx!)) (:conn ht)
                      (catch Throwable e
                        (swap! notes conj {:same-conn-unusable (ex-message e)})
                        (try (d/release (:conn ht)) (catch Throwable _))
                        (tail/reset-state!)
                        (d/connect (:cfg ht))))
            same-conn? (identical? conn (:conn ht))]
        ;; the probe transaction above ran on ht only if the conn survived
        (when-not same-conn? nil)
        (try
          (let [r2 (Random. 23)]
            (dotimes [_ 40]
              (let [tx [(m/update-datom r2 n-entities)]]
                (d/transact conn tx) (d/transact (:conn hr) tx))))
          ;; ht additionally has the one probe update when the conn survived; compare on
          ;; a cold reopen against what the live connection itself believes
          (let [live @conn]
            (d/release conn) (tail/reset-state!)
            (let [cold (d/connect (:cfg ht))]
              (try
                (check :cold-vs-live @cold live)
                (swap! notes conj {:cold-datoms (count (d/datoms @cold :eavt))
                                   :ref-datoms (count (d/datoms @(:conn hr) :eavt))
                                   :bad-entity-present? (some? (d/q '[:find ?e . :in $ ?id :where [?e :e/id ?id]]
                                                                    @cold (+ n-entities 1)))})
                (finally (d/release cold)))))
          (catch Throwable e (swap! failures conj {:phase :after-failure :error (ex-message e)}))))
      {:tail? tail? :fail-at fail-at :failures @failures :notes @notes}
      (finally
        (reset! tail/checkpoint-every nil)
        (try (d/release (:conn hr)) (catch Throwable _))
        (m/del-tree! (io/file (:path ht)))
        (m/del-tree! (io/file (:path hr)))))))

(defn gc-test
  "gc-storage on a tail store: keeping all commits must keep old commits loadable;
   dropping history must keep the head (and what it depends on) intact."
  [every n-entities]
  (reset! tail/checkpoint-every nil)
  (tail/reset-state!)
  (let [ht (make-tail "gc-tail") hr (make-ref "gc-ref")
        failures (atom []) notes (atom []) cids (atom [])
        r (Random. 31)
        check (fn [phase a b] (when-let [f (same-db? a b)] (swap! failures conj (assoc f :phase phase))))
        both (fn [tx] (let [ra (d/transact (:conn ht) tx) rb (d/transact (:conn hr) tx)]
                        (swap! cids conj [(get-in ra [:db-after :meta :datahike/commit-id])
                                          (get-in rb [:db-after :meta :datahike/commit-id])])))]
    (try
      (m/seed! ht n-entities 2000) (m/seed! hr n-entities 2000)
      (reset! tail/checkpoint-every every)
      (dotimes [i (+ (* 4 every) 6)]
        (both (if (zero? (mod i 7)) [(m/new-entity r (+ n-entities i))] [(m/update-datom r n-entities)])))
      (let [store (:store @(:conn ht)) rstore (:store @(:conn hr))
            files #(:files (m/dir-stats (:path ht)))
            f0 (files)]
        ;; 1. keep everything
        (let [removed @(d/gc-storage (:conn ht))]
          (swap! notes conj {:gc :keep-all :files-before f0 :files-after (files)
                             :removed (if (coll? removed) (count removed) removed)}))
        (check :head-after-keep-all (dv/commit-as-db store (first (last @cids))) @(:conn hr))
        (doseq [j [3 (+ every 2) (* 2 every) (+ (* 3 every) 4)]]
          (let [[ca cb] (nth @cids j)]
            (try (check [:historical j] (dv/commit-as-db store ca) (dv/commit-as-db rstore cb))
                 (catch Throwable e (swap! failures conj {:phase [:historical j] :error (ex-message e)})))))
        ;; 2. drop all history before now
        (Thread/sleep 50)
        (let [f1 (files)
              removed @(d/gc-storage (:conn ht) (java.util.Date.))]
          (swap! notes conj {:gc :drop-history :files-before f1 :files-after (files)
                             :removed (if (coll? removed) (count removed) removed)}))
        (try (check :head-after-drop (dv/commit-as-db store (first (last @cids))) @(:conn hr))
             (catch Throwable e (swap! failures conj {:phase :head-after-drop :error (ex-message e)})))
        ;; 3. keep writing, then read cold
        (dotimes [_ (+ every 3)] (both [(m/update-datom r n-entities)]))
        (d/release (:conn ht)) (tail/reset-state!)
        (let [cold (d/connect (:cfg ht))]
          (try (check :cold-after-gc-and-writes @cold @(:conn hr))
               (finally (d/release cold)))))
      {:failures @failures :notes @notes}
      (finally
        (reset! tail/checkpoint-every nil)
        (try (d/release (:conn hr)) (catch Throwable _))
        (m/del-tree! (io/file (:path ht)))
        (m/del-tree! (io/file (:path hr)))))))


;; ---- read-side cost ----

(defn- reads [db] (:reads @(:stats (._storage ^PersistentSortedSet (:eavt db)))))

(defn- timed [db f]
  (let [r0 (reads db) t0 (System/nanoTime) v (f)]
    {:ms (/ (- (System/nanoTime) t0) 1e6) :reads (- (reads db) r0) :v v}))

(defn cold-metrics
  "Fresh connection (node cache released with the old one), then: open, 100 point
   lookups, one attribute scan, one full scan. Median of `reps` fresh connections."
  [cfg n-entities reps]
  (let [one (fn []
              (let [t0 (System/nanoTime)
                    conn (d/connect cfg)
                    db @conn
                    open-ms (/ (- (System/nanoTime) t0) 1e6)
                    open-reads (reads db)
                    r (Random. 9)
                    ids (vec (repeatedly 100 #(.nextInt r (int n-entities))))
                    lk (timed db #(reduce + 0 (map (fn [id] (if-let [x (first (d/datoms db :avet :e/id id))] (count (seq (d/datoms db :eavt (.-e x)))) 0)) ids)))
                    sa (timed db #(count (d/datoms db :aevt :e/name)))
                    sf (timed db #(count (d/datoms db :eavt)))]
                (d/release conn)
                {:open-ms open-ms :open-reads open-reads
                 :lookup-ms (:ms lk) :lookup-reads (:reads lk)
                 :attr-scan-ms (:ms sa) :attr-scan-reads (:reads sa)
                 :full-scan-ms (:ms sf) :full-scan-reads (:reads sf)}))
        runs (vec (repeatedly reps one))
        med (fn [kk] (nth (sort (map kk runs)) (quot reps 2)))]
    (into {} (for [kk (keys (first runs))] [kk (let [v (med kk)] (if (float? v) (/ (Math/round (* 10.0 v)) 10.0) v))]))))

(defn follower-metrics
  "A reader that picks up the head as a NEW db value (nodes cached, roots rebuilt):
   median ms over `reps` fresh db values for (a) just obtaining the db, (b) iterating
   one attribute (40k datoms), (c) iterating the whole EAVT index."
  [conn reps]
  (let [store (:store @conn) cid (get-in @conn [:meta :datahike/commit-id])
        ms (fn [t0] (/ (- (System/nanoTime) t0) 1e6))
        iter (fn [xs] (reduce (fn [a _] (inc a)) 0 xs))
        one (fn [] (let [t0 (System/nanoTime)
                         db (dv/commit-as-db store cid)
                         open (ms t0)
                         t1 (System/nanoTime) _ (iter (d/datoms db :aevt :e/name)) attr (ms t1)
                         t2 (System/nanoTime) _ (iter (d/datoms db :eavt)) full (ms t2)]
                     {:open open :attr attr :full full}))
        _ (dotimes [_ 3] (one))
        runs (vec (repeatedly reps one))
        med (fn [kk] (/ (Math/round (* 10.0 (nth (sort (map kk runs)) (quot reps 2)))) 10.0))]
    {:open (med :open) :attr (med :attr) :full (med :full)}))

;; ---- per-commit anatomy: what is written, and what a reader fetches ----

(defn trace
  "Warm up `warm` commits, then trace `n` commits one by one. Per commit:
   :w  writes  {:commit-rec b :head-rec b :segment b :leaves [n bytes] :branches [n bytes] :other [n bytes]}
   :open-head  [gets bytes] to obtain this commit as the head, cold, before any tree node
   :open-hist  [gets bytes] to obtain it later as a historical commit"
  [n-entities every warm n]
  (reset! tail/checkpoint-every nil) (tail/reset-state!)
  (let [ht (make-tail "trace") wlog (atom []) r (Random. 5)]
    (try
      (m/seed! ht n-entities 2000)
      (reset! tail/checkpoint-budgets [0 0]) (reset! tail/checkpoint-every every)
      (m/hook! ht wlog)
      (let [store (:store @(:conn ht))
            flen (fn [kk] (.length (io/file (:path ht) (kd/key->store-key kk))))
            step (fn [] (reset! wlog [])
                   (let [ra (d/transact (:conn ht) [(m/update-datom r n-entities)])]
                     [(get-in ra [:db-after :meta :datahike/commit-id]) (vec (distinct @wlog))]))]
        (dotimes [_ warm] (step))
        (vec (for [i (range n)]
               (let [[cid ws] (step)
                     cls (map #(assoc %2 :key %1) ws (m/classify ht ws))
                     sum (fn [p] (let [xs (filter p cls)] [(count xs) (reduce + 0 (map :bytes xs))]))
                     seg? #(and (= :record (:kind %)) (not= cid (:key %)))
                     head (k/get store :db nil {:sync? true})
                     crec (k/get store cid nil {:sync? true})
                     io (fn [self rec] (let [ks (cons self (tail/deps store rec))]
                                         [(count ks) (reduce + 0 (map flen ks))]))]
                 {:i (+ warm i)
                  :kind (if (:tail crec) :tail :checkpoint)
                  :w {:commit-rec (flen cid) :head-rec (flen :db)
                      :segment (second (sum seg?))
                      :leaves (sum #(= :leaf (:kind %))) :branches (sum #(= :branch (:kind %)))
                      :other (sum #(and (keyword? (:kind %)) (not= :db (:kind %))))}
                  :total [(count ws) (reduce + 0 (map :bytes cls))]
                  :open-head (io :db head) :open-hist (io cid crec)}))))
      (finally
        (reset! tail/checkpoint-every nil)
        (try (d/release (:conn ht)) (catch Throwable _))
        (m/del-tree! (io/file (:path ht)))))))
