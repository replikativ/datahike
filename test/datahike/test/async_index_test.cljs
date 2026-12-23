(ns datahike.test.async-index-test
  (:require [cljs.test :refer [is testing] :include-macros true]
            [clojure.core.async :as a :refer [<!]]
            [datahike.constants :refer [tx0]]
            [datahike.datom :as dd]
            [datahike.index.interface :as di]
            [datahike.index.persistent-set :as dip]
            [datahike.test.async :refer-macros [deftest-async]]
            [datahike.test.cold-index :as cold]
            [is.simm.partial-cps.async :refer [await] :refer-macros [async]]
            [is.simm.partial-cps.sequence :as ps]))

(def ^:private suspendable {:sync? false})

(defn- row [i] (dd/datom i :score i (inc tx0)))

(defn- fixture [order]
  (di/init-index :datahike.index/persistent-set {:datahike/branching-factor 8}
                 (mapv row (range 1 130)) order 0 {:indexed #{:score}}))

(defn- scan [expr xf]
  (async (await (ps/into [] xf (await expr)))))

(deftest-async index-read-parity
  (doseq [order [:eavt :aevt :avet]]
    (let [index (fixture order)
          lo (row 6)
          hi (row 111)
          cmp (dip/slice-comparator-constructor order lo hi)
          probe (if (= order :avet) (dd/datom 0 :score 6 tx0) (dd/datom 6 :score nil tx0))
          expected (vec (di/-slice index lo hi order))
          snapshot (cold/snapshot! index)]
      (is (= 106 (count expected)))
      (is (= lo (di/-lookup-prefix index probe order)))
      (is (= (row 7) (di/-lookup-ge index (dd/datom 6 :score 7 tx0))))
      (doseq [opts [{} {:sync? true}]]
        (is (= expected (vec (di/-slice index lo hi order opts))))
        (is (= (rseq expected) (di/-rslice index hi lo order opts)))
        (is (= (count expected) (di/-count-slice index lo hi cmp opts)))
        (is (= lo (di/-lookup-prefix index probe order opts)))
        (is (= lo (di/-lookup-ge index lo opts))))
      (doseq [[label read-index expected-value]
              [[:forward #(scan (di/-slice % lo hi order suspendable) identity) expected]
               [:reverse #(scan (di/-rslice % hi lo order suspendable) identity) (vec (rseq expected))]
               [:count #(di/-count-slice % lo hi cmp suspendable) (count expected)]
               [:prefix #(di/-lookup-prefix % probe order suspendable) lo]
               [:prefix-miss #(di/-lookup-prefix % (row 150) order suspendable) nil]
               [:ceiling #(di/-lookup-ge % (dd/datom 6 :score 7 tx0) suspendable) (row 7)]
               [:past-end #(di/-lookup-ge % (row 150) suspendable) nil]
               [:single #(scan (di/-slice % hi hi order suspendable) identity) [hi]]
               [:empty #(scan (di/-slice % (row 150) (row 151) order suspendable) identity) []]]]
        (testing (str order " " label)
          (is (= {:value expected-value :inline? true} (<! (cold/run (read-index index)))))
          (is (= {:value expected-value :inline? false}
                 (<! (cold/run (read-index (cold/restore snapshot)))))))))))

(deftest-async lazy-demand-and-cache-residency
  (let [snapshot (cold/snapshot! (fixture :eavt))
        reads (atom 0)
        restore #(cold/restore snapshot % (fn [_ node] (swap! reads inc) (a/go node)))
        index (restore 1)
        open #(di/-slice % (row 1) (row 129) :eavt suspendable)]
    (is (zero? @reads) "restoring an index must not read the root")
    (is (= :storage/sync-read-unavailable
           (try (di/-slice index (row 1) (row 129) :eavt) nil
                (catch :default e (:error (ex-data e))))))
    (is (zero? @reads) "synchronous failure must not start background reads")
    (let [first-page (<! (cold/run (open index)))
          seek-reads @reads
          cursor (:value first-page)]
      (is (false? (:inline? first-page)))
      (is (satisfies? ps/PAsyncChunkedSeq cursor))
      (is (= [(row 1)] (:value (<! (cold/run (ps/into [] (take 1) cursor))))))
      (is (< @reads (count (:nodes snapshot))) "early stop leaves interior leaves unread")
      (is (> seek-reads 1) "a multi-level seek loads more than the root"))
    (let [resident (restore 512)
          all #(scan (open resident) identity)
          first-pass (<! (cold/run (all)))
          before @reads]
      (is (= {:inline? false :value (mapv row (range 1 130))} first-pass))
      (is (= (assoc first-pass :inline? true) (<! (cold/run (all)))))
      (is (= before @reads) "a fully resident traversal stays on the calling stack"))))

(deftest-async failure-after-the-seek
  (let [fail? (atom false)
        error (ex-info "later page failed" {:error ::late-read})
        index (cold/restore (cold/snapshot! (fixture :eavt)) 1
                            (fn [_ node] (a/go (if @fail? error node))))
        seek (<! (cold/run (di/-slice index (row 1) (row 129) :eavt suspendable)))]
    (is (some? (:value seek)))
    (reset! fail? true)
    (let [out (<! (cold/run (ps/into [] (:value seek))))]
      ;; Konserve may wrap the original exception at the channel boundary.
      (is (= ::late-read (:error (ex-data (:error out)))))
      (is (false? (:inline? out))))))

(deftest-async overlapping-readers
  ;; Park the first root load. A second reader must be able to finish
  ;; independently even if it evicts nodes the first reader will revisit.
  (let [gate (a/promise-chan)
        parked (a/promise-chan)
        first? (atom true)
        index (cold/restore (cold/snapshot! (fixture :eavt)) 1
                            (fn [_ node]
                              (if (compare-and-set! first? true false)
                                (a/go (a/>! parked true) (<! gate) node)
                                (a/go node))))
        scan! (fn [lo hi]
                (cold/run (scan (di/-slice index (row lo) (row hi) :eavt suspendable) identity)))
        first-result (scan! 1 75)
        [started _] (a/alts! [parked first-result])
        second-result (scan! 52 129)]
    (try
      (is (true? started) "the first root read must be parked")
      (is (= {:value (mapv row (range 52 130)) :inline? false} (<! second-result)))
      (is (nil? (a/poll! first-result)))
      (finally (a/close! gate)))
    (is (= {:value (mapv row (range 1 76)) :inline? false} (<! first-result)))))

(deftest-async mutation-parity
  (doseq [order [:eavt :aevt :avet]]
    (let [tree (fixture order)
          snapshot (cold/snapshot! tree)
          old (row 37)
          replacement (dd/datom 37 :score 201 (+ tx0 2))
          lo (dd/datom nil nil nil tx0)
          hi (dd/datom nil nil nil datahike.constants/txmax)]
      (doseq [[label change]
              [[:insert #(di/-insert %1 (row 150) order 0 %2)]
               [:duplicate #(di/-insert %1 old order 0 %2)]
               [:remove #(di/-remove %1 old order 0 %2)]
               [:overwrite #(di/-upsert %1 replacement order 0 old %2)]
               [:history #(di/-temporal-upsert %1 replacement order 0 old %2)]
               [:history-insert #(di/-temporal-insert %1 (row 150) order 0 %2)]]]
        (testing (str order " " label)
          (let [expected (cold/facts (change tree {:sync? true}))
                result (<! (cold/run (change (cold/restore snapshot) suspendable)))]
            (is (false? (:inline? result)))
            (is (nil? (:error result)))
            (is (some? (:value result)))
            (when-let [index (:value result)]
              (is (= expected
                     (cold/facts (:value (<! (cold/run (scan (di/-slice index lo hi order suspendable) identity))))))))))))))
