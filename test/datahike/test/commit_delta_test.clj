(ns datahike.test.commit-delta-test
  "Commits between two checkpoints hold the change of their index roots instead of writing
   them (`datahike.commit-delta`)."
  (:require [boring.core :as boring]
            [clojure.core.async :as async]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [clojure.test.check :as tc]
            [clojure.test.check.generators :as gen]
            [clojure.test.check.properties :as prop]
            [datahike.api :as d]
            [datahike.audit :as audit]
            [datahike.cbor :as cbor]
            [datahike.commit-delta :as delta]
            [datahike.gc :as gc]
            [datahike.gc-roots :as roots]
            [datahike.index.interface :as di]
            [datahike.kabel.walker :as walker]
            [datahike.migrate.fs :as fs]
            [datahike.store-keys :as keys]
            [datahike.versioning :as v]
            [datahike.writing :as dw]
            [konserve.core :as k]
            [org.replikativ.persistent-sorted-set.impl.nodes :as nodes]
            [superv.async :refer [<?? S]])
  (:import [java.lang.ref Reference]
           [java.util Date]
           [org.replikativ.persistent_sorted_set PersistentSortedSet]))

(def ^:private schema
  [{:db/ident :n :db/valueType :db.type/long :db/cardinality :db.cardinality/one :db/index true}
   {:db/ident :s :db/valueType :db.type/string :db/cardinality :db.cardinality/one}])

(def ^:private first-id 17592186051000)

(defn- config [extra]
  (merge {:store {:backend :file :path (fs/temp-store-path! "dh-commit-delta") :id (random-uuid)}
          :schema-flexibility :write :keep-history? true
          :writer {:backend :self :writer-ownership :exclusive}}
         extra))

(defn- with-db*
  "Calls `f` with a connection in an atom, which it may replace, and the configuration."
  [extra f]
  (let [cfg (config extra)]
    (d/create-database cfg)
    (let [conn (atom (d/connect cfg))]
      (try
        (d/transact @conn schema)
        (f conn cfg)
        (finally
          (d/release @conn)
          (d/delete-database cfg))))))

(defn- reopen! [conn cfg]
  (d/release @conn)
  (reset! conn (d/connect cfg)))

(defn- record
  ([conn] (record conn :main))
  ([conn branch-or-cid] (k/get (:store @(:wrapped-atom conn)) (keys/named branch-or-cid) nil {:sync? true})))

(def ^:private indexes [:eavt :aevt :avet :temporal-eavt :temporal-aevt :temporal-avet])

(defn- content
  "Every datom of every index, in order."
  [db]
  (into {} (map (fn [i] [i (mapv (juxt :e :a :v :tx :added) (some-> (get db i) seq))])) indexes))

(defn- collect! [conn before]
  (<?? S (gc/gc-storage! @conn before {:min-age-ms 0})))

(defn- small-writes! [conn n]
  (dotimes [i n]
    (d/transact conn [{:db/id (+ first-id (mod (* 7 i) 300)) :n (+ 5000 i) :s (str "change " i)}])))

(defn- fill! [conn]
  (d/transact conn (mapv (fn [i] {:db/id (+ first-id i) :n i :s (str "entity " i)}) (range 300))))

(deftest a-small-commit-writes-its-record-only
  (doseq [extra [{} {:crypto-hash? true} {:commit-graph? false} {:keep-history? false}]]
    (testing (pr-str extra)
      (with-db* (merge {:index-config {:branching-factor 64 :diff-buf-size 64}} extra)
        (fn [conn cfg]
          (fill! @conn)
          (let [objects #(count (k/keys (:store @@conn) {:sync? true}))
                _ (small-writes! @conn 1)
                before (objects)]
            (small-writes! @conn 10)
            ;; the values are new, so AVET can split a leaf now and then
            (is (<= (if (false? (:commit-graph? extra)) 0 10)
                    (- (objects) before)
                    (if (false? (:commit-graph? extra)) 10 20)))
            (let [{:keys [delta indexes eavt-root]} (record @conn)]
              (is (some? delta))
              (is (nil? eavt-root))
              (is (not (k/exists? (:store @@conn) (first (:eavt indexes)) {:sync? true}))
                  "the root it names has no object")
              (doseq [key (delta/dependencies {:delta delta})]
                (is (k/exists? (:store @@conn) key {:sync? true}))))
            (let [was (content @@conn)]
              (reopen! conn cfg)
              (is (= was (content @@conn))))))))))

(def ^:private gen-steps
  (gen/vector
   (gen/frequency
    [[12 (gen/fmap (fn [ops] [:transact ops])
                   (gen/vector (gen/tuple (gen/elements [:add :add :add :retract :entity])
                                          (gen/choose 1 120) (gen/choose 0 400))
                               1 12))]
     [2 (gen/tuple (gen/return :many) (gen/choose 1 120))]
     [1 (gen/tuple (gen/return :purge) (gen/choose 1 120))]
     [2 (gen/return [:reopen])]
     [1 (gen/return [:gc])]
     [1 (gen/return [:forget])]
     [2 (gen/return [:branch])]
     [2 (gen/tuple (gen/return :switch) (gen/choose 0 9))]
     [1 (gen/tuple (gen/return :merge) (gen/choose 0 9))]])
   5 25))

(defn- tx-data [db ops]
  (->> ops
       (reduce (fn [m [op e n]] (assoc m (+ first-id e) [op n])) {})
       (keep (fn [[e [op n]]]
               (case op
                 :add {:db/id e :n n :s (str n)}
                 :retract (when-let [old (:v (first (d/datoms db :eavt e :n)))] [:db/retract e :n old])
                 :entity (when (first (d/datoms db :eavt e)) [:db/retractEntity e]))))
       vec))

(defn- forget-nodes!
  "Do to the indexes of `db` what the garbage collector may do at any time when memory is
   short, and empty the node cache."
  [db]
  (doseq [k indexes
          :let [root (some-> ^PersistentSortedSet (get db k) (.-_root))]
          :when (instance? Reference root)]
    (.clear ^Reference root))
  (reset! (-> db :store :storage :cache) @(di/make-node-cache 10)))

(defn- as-a-new-reader
  "The store of `db` for a reader that has neither nodes nor what the writer knows of commits."
  [db]
  (let [store (:store db)
        cache (atom @(di/make-node-cache 1000))]
    (-> store
        (assoc delta/states-key (delta/new-states))
        (assoc :storage (assoc (:storage store) :cache cache)))))

(defn- run-steps
  "Runs `steps` and checks after each that what is stored is what the connection has, and
   that every head, and every commit since the last collection, still reads as it was.
   Returns true or what was wrong."
  [extra steps]
  (let [result (atom true)]
    (with-db* extra
      (fn [conn cfg]
        (let [graph? (:commit-graph? cfg true)
              others (fn [heads branch n] (when-let [bs (seq (remove #{branch} (keys heads)))] (nth (sort bs) (mod n (count bs)))))]
          (loop [[[op arg] & steps] steps, commits {}, heads {}, branch :main, n 0]
            (if op
              (let [to (case op
                         :branch (when graph? (keyword (str "b" n)))
                         :switch (others heads branch arg)
                         nil)
                    now (or to branch)]
                (case op
                  :transact (d/transact @conn (tx-data @@conn arg))
                  :many (d/transact @conn (mapv (fn [i] {:db/id (+ first-id i) :n (+ arg i) :s (str arg)}) (range 120)))
                  :purge (when (and (:keep-history? cfg true) (first (d/datoms (d/history @@conn) :eavt (+ first-id arg))))
                           (d/transact @conn [[:db.purge/entity (+ first-id arg)]]))
                  :reopen (reopen! conn (assoc cfg :branch branch))
                  :gc (collect! @conn (Date.))
                  :forget (forget-nodes! @(:wrapped-atom @conn))
                  :branch (when to
                            (v/branch! @conn branch to)
                            (reopen! conn (assoc cfg :branch to)))
                  :switch (when to (reopen! conn (assoc cfg :branch to)))
                  :merge (when-let [other (and graph? (others heads branch arg))]
                           (v/merge! @conn #{branch other} (tx-data @@conn [[:add (inc arg) n]]))))
                (let [db @@conn
                      was (content db)
                      cid (get-in db [:meta :datahike/commit-id])
                      commits (cond (= :gc op) {} (and graph? (not= :purge op)) (assoc commits cid was) :else commits)
                      heads (assoc heads now was)
                      cold (v/branch-as-db (:store db) now)
                      bad (cond
                            (not= was (content cold)) :head
                            (not= (count (:eavt db)) (count (:eavt cold))) :count
                            (and graph? (not= was (content (v/commit-as-db (:store db) cid)))) :commit
                            (and (:crypto-hash? cfg)
                                 (not= :ok (get-in (audit/verify-chain db nil {:deep? true :limit 1}) [:deep :status])))
                            :audit)]
                  (if bad
                    (reset! result [bad op n])
                    (recur steps commits heads now (inc n)))))
              (let [db @(:wrapped-atom @conn)]
                (doseq [[cid was] commits
                        store [(:store db) (as-a-new-reader db)]]
                  (when (not= was (content (v/commit-as-db store cid)))
                    (reset! result [:old-commit cid])))
                (doseq [[head was] heads]
                  (when (not= was (content (v/branch-as-db (as-a-new-reader db) head)))
                    (reset! result [:other-head head])))))))))
    @result))

(def ^:dynamic *runs*
  "For each configuration. Bind it to more after a change to `datahike.commit-delta`."
  1)

(deftest every-commit-reads-as-it-was-written
  (doseq [extra [{:index-config {:branching-factor 8 :diff-buf-size 32}}
                 {:index-config {:branching-factor 8 :diff-buf-size 0}}
                 {:index-config {:branching-factor 8 :diff-buf-size 32} :crypto-hash? true}
                 {:index-config {:branching-factor 8 :diff-buf-size 32} :commit-graph? false}
                 {:index-config {:branching-factor 64 :diff-buf-size 32} :keep-history? false
                  :writer {:backend :self :writer-ownership :shared}}]
          limits [{:commits 4} {:commits 64 :weight 3000} {:commits 16 :buffer 6}]]
    (testing (pr-str extra limits)
      (with-redefs [delta/max-commits (:commits limits)
                    delta/max-weight (:weight limits 131072)
                    delta/root-buffer (:buffer limits 8192)]
        (let [r (tc/quick-check *runs* (prop/for-all [steps gen-steps]
                                                     (= true (run-steps extra steps)))
                                :max-size 40)]
          (is (true? (:pass? r))
              (pr-str (:seed r) (get-in r [:shrunk :smallest])
                      (some->> (get-in r [:shrunk :smallest]) first (run-steps extra)))))))))

(deftest a-commit-builds-on-one-record-for-each-bit-of-its-number
  (with-redefs [delta/max-commits 16]
    (with-db* {:index-config {:branching-factor 16 :diff-buf-size 64}}
      (fn [conn cfg]
        (fill! @conn)
        (while (:delta (record @conn)) (small-writes! @conn 1))
        (let [step (fn [] (small-writes! @conn 1)
                     (let [{:keys [delta meta]} (record @conn)]
                       [(:datahike/commit-id meta) (:commits delta 0) (:gap delta)]))
              by-number (loop [seen {}]
                          (let [[cid n gap] (step)]
                            (if (zero? n) seen (recur (assoc seen n [cid gap])))))
              numbers (fn [gap] (mapv (into {} (map (fn [[n [cid _]]] [cid n])) by-number) gap))]
          (is (= (range 1 16) (sort (keys by-number))))
          (is (= {1 [] 2 [] 3 [2] 4 [] 5 [4] 6 [4] 7 [4 6] 8 [] 11 [8 10] 15 [8 12 14]}
                 (select-keys (update-vals by-number (comp numbers second)) [1 2 3 4 5 6 7 8 11 15])))
          (is (zero? (second [nil (:commits (:delta (record @conn)) 0)])) "commit 16 is the next checkpoint")
          (testing "reopening does not start over"
            (dotimes [_ 5] (step))
            (reopen! conn cfg)
            (let [[_ n gap] (step)]
              (is (= 6 n))
              (is (= 1 (count gap))))))))))

(deftest a-commit-opens-in-two-round-trips
  ;; The reads of a round trip are issued together, so none may follow from another one.
  (doseq [crypto? [false true]]
    (with-redefs [delta/max-commits 64]
      (with-db* {:index-config {:branching-factor 16 :diff-buf-size 64} :crypto-hash? crypto?}
        (fn [conn _]
          (fill! @conn)
          (while (:delta (record @conn)) (small-writes! @conn 1))
          (let [cids (vec (for [_ (range 63)] (do (small-writes! @conn 1) (get-in @@conn [:meta :datahike/commit-id]))))
                read-all @#'delta/read-all]
            (doseq [n [1 2 7 32 33 62 63]
                    :let [cid (nth cids (dec n))
                          store (as-a-new-reader @(:wrapped-atom @conn))
                          rec (k/get store [:commit cid] nil {:sync? true})
                          rounds (atom [])]]
              (is (= n (:commits (:delta rec))))
              (with-redefs [delta/read-all (fn [store ks opts] (when (seq ks) (swap! rounds conj (set ks))) (read-all store ks opts))]
                (delta/resolve-roots store rec {:sync? true}))
              (is (= [(delta/dependencies rec)] @rounds) "all of it at once")
              (is (= (Long/bitCount n) (inc (count (:gap (:delta rec)))))))))))))

(deftest a-large-commit-is-a-checkpoint
  (with-db* {:index-config {:branching-factor 16 :diff-buf-size 64}}
    (fn [conn cfg]
      (small-writes! @conn 3)
      (is (some? (:delta (record @conn))))
      (testing "by its number of datoms"
        (d/transact @conn (mapv (fn [i] {:db/id (+ first-id 2000 i) :n i}) (range 2000)))
        (is (nil? (:delta (record @conn)))))
      (testing "by the size of its values, which is known only when it is described"
        (small-writes! @conn 1)
        (is (some? (:delta (record @conn))))
        (d/transact @conn [{:db/id first-id :s (apply str (repeat delta/max-weight "x"))}])
        (is (nil? (:delta (record @conn)))))
      (let [was (content @@conn)]
        (reopen! conn cfg)
        (is (= was (content @@conn)))))))

(defn- files-with [cfg ^String text]
  (count (filter #(and (.isFile ^java.io.File %) (str/includes? (slurp % :encoding "ISO-8859-1") text))
                 (file-seq (io/file (get-in cfg [:store :path]))))))

(deftest a-purge-erases
  (doseq [commit-graph? [true false]]
    (with-db* {:index-config {:branching-factor 16 :diff-buf-size 64} :commit-graph? commit-graph?
               :store {:backend :file :path (fs/temp-store-path! "dh-commit-delta-purge") :id (random-uuid)
                       :config {:encoding {:compressor {:type :none}}}}}
      (fn [conn cfg]
        (fill! @conn)
        (small-writes! @conn 3)
        (let [secret "a-value-to-erase"]
          (d/transact @conn [{:db/id 17592186051007 :s secret}])
          (small-writes! @conn 2)
          (d/transact @conn [{:db/id 17592186051007 :s "another value"}])
          (small-writes! @conn 2)
          (is (pos? (files-with cfg secret)))
          (d/transact @conn [[:db/purge 17592186051007 :s secret]])
          (is (nil? (:delta (record @conn))) "it does not build on the commits that have the value")
          (small-writes! @conn 2)
          (collect! @conn (Date.))
          (is (zero? (files-with cfg secret)))
          (reopen! conn cfg)
          (is (= [] (filterv #(= secret (:v %)) (d/datoms (d/history @@conn) :eavt)))))))))

(defn- buffered
  "The numbers of buffered changes of the branches of `index`, as they are stored: that of its
   root, and those of the branches below it."
  [conn index]
  (let [{:keys [store] :as db} @(:wrapped-atom conn)
        blob #(let [node (k/get store % nil {:sync? true})]
                (when-not (instance? org.replikativ.persistent_sorted_set.Leaf node)
                  (nodes/node->blob node)))
        size #(reduce + 0 (map count (vals (:slots %))))
        root (blob (.-_address ^PersistentSortedSet (get db index)))]
    [(size root)
     (loop [below (:addresses root), sizes []]
       (if-let [blobs (seq (keep blob below))]
         (recur (mapcat :addresses blobs) (into sizes (map size) blobs))
         sizes))]))

(defn- checkpoint! [conn]
  (loop []
    (small-writes! conn 1)
    (when (:delta (record conn)) (recur))))

(deftest after-a-checkpoint-every-branch-can-hold-changes
  (with-redefs [delta/max-commits 5
                delta/checkpoint-buffers (constantly {:root-buffer 24 :branch-buffer 12})]
    (doseq [keep-history? [true false]]
      (testing (str "history: " keep-history?)
        (with-db* {:index-config {:branching-factor 8 :diff-buf-size 64} :keep-history? keep-history?}
          (fn [conn cfg]
            (fill! @conn)
            (let [held (vec (for [_ (range 12)]
                              (do (small-writes! @conn 7)
                                  (checkpoint! @conn)
                                  (vec (for [index (cond->> indexes (not keep-history?) (take 3))]
                                         (buffered @conn index))))))]
              (is (every? (fn [[root below]] (and (<= root 24) (every? #(<= % 12) below))) (mapcat identity held)))
              (is (some (fn [[root _]] (pos? root)) (mapcat identity held)))
              (is (some (fn [[_ below]] (some pos? below)) (mapcat identity held))))
            (let [was (content @@conn)]
              (reopen! conn cfg)
              (is (= was (content @@conn))))))))))

(deftest a-purge-erases-what-a-root-has-replaced
  ;; The current index does not change with this purge, and its root is stored already. It says
  ;; that the value is not in a leaf any more which still has it.
  (with-redefs [delta/max-commits 5]
    (with-db* {:index-config {:branching-factor 16 :diff-buf-size 64}
               :store {:backend :file :path (fs/temp-store-path! "dh-commit-delta-purge") :id (random-uuid)
                       :config {:encoding {:compressor {:type :none}}}}}
      (fn [conn cfg]
        (let [secret "a-value-to-erase"]
          (d/transact @conn (mapv (fn [i] {:db/id (+ first-id i) :n i :s (if (= i 7) secret (str "entity " i))}) (range 300)))
          (checkpoint! @conn)
          (d/transact @conn [{:db/id 17592186051007 :s "another value"}])
          (checkpoint! @conn)
          (collect! @conn (Date.))
          (is (pos? (files-with cfg secret)))
          (is (pos? (first (buffered @conn :eavt))))
          (d/transact @conn [[:db.history.purge/before (Date.)]])
          (collect! @conn (Date.))
          (is (zero? (files-with cfg secret))))))))

(def ^:private uncompressed
  {:store {:backend :file :path nil :id nil :config {:encoding {:compressor {:type :none}}}}})

(defn- with-readable-files* [extra f]
  (with-db* (assoc extra :store (assoc (:store uncompressed)
                                       :path (fs/temp-store-path! "dh-commit-delta-purge") :id (random-uuid)))
    f))

(deftest a-purge-erases-without-history-too
  (doseq [keep-history? [true false]
          purge [[:db/purge 17592186051007 :quiet "a-value-to-erase"]
                 [:db.purge/attribute 17592186051007 :quiet]
                 [:db.purge/entity 17592186051007]]
          reopen? [false true]]
    (testing (pr-str keep-history? purge reopen?)
      (with-redefs [delta/max-commits 8]
        (with-readable-files* {:index-config {:branching-factor 16 :diff-buf-size 64} :keep-history? keep-history?}
          (fn [conn cfg]
            (d/transact @conn [{:db/ident :quiet :db/valueType :db.type/string :db/cardinality :db.cardinality/one
                                :db/index true :db/noHistory true}])
            (let [secret "a-value-to-erase"]
              (d/transact @conn (mapv (fn [i] {:db/id (+ first-id i) :n i :quiet (str "entity " i)}) (range 1000)))
              (checkpoint! @conn)
              (d/transact @conn [{:db/id 17592186051007 :quiet secret}])
              (checkpoint! @conn)
              (d/transact @conn (mapv (fn [e] {:db/id e :n (- e)}) (map (partial + first-id) [300 600 900])))
              (checkpoint! @conn)
              (is (pos? (files-with cfg secret)))
              (when reopen? (reopen! conn cfg))
              (d/transact @conn [purge])
              (is (nil? (:delta (record @conn))) "it does not build on the commits that have the value")
              (is (pos? (first (buffered @conn :eavt))) "other changes stay where they are")
              (collect! @conn (Date.))
              (is (zero? (files-with cfg secret)))
              (let [was (content @@conn)]
                (reopen! conn cfg)
                (is (= was (content @@conn)))
                (is (= (if (= :db.purge/entity (first purge)) [] [7])
                       (mapv :v (d/datoms @@conn :eavt 17592186051007 :n))))))))))))

(deftest a-purge-erases-whatever-its-commit-is-put-on
  ;; The value comes from an older commit than the one that is given as its parent, whose
  ;; transactions are later than the purge.
  (with-redefs [delta/max-commits 4]
    (with-readable-files* {}
      (fn [conn cfg]
        (let [secret "a-value-to-erase"
              head #(get-in @@conn [:meta :datahike/commit-id])]
          (d/transact @conn (mapv (fn [i] {:db/id (+ first-id i) :n i}) (range 3000)))
          (checkpoint! @conn)
          (let [before (head)]
            (d/transact @conn (mapv (fn [i] {:db/id (+ first-id i) :s (if (= i 7) secret (str "entity " i))}) (range 3000)))
            (checkpoint! @conn)
            (let [store (:store @@conn)
                  old (v/commit-as-db store (head))
                  _ (small-writes! @conn 6)
                  purged (:db-after (d/with old [[:db/purge 17592186051007 :s secret] [:db/add 17592186051007 :s "another value"]]))]
              (v/force-branch! purged :clean #{(head)})
              (is (nil? (:delta (record @conn :clean))))
              (v/force-branch! (v/commit-as-db store before) :main #{before})
              (reopen! conn cfg)
              (collect! @conn (Date.))
              (is (zero? (files-with cfg secret)))
              (is (= 3000 (count (d/datoms (v/branch-as-db (:store @@conn) :clean) :aevt :s)))))))))))

(deftest a-replica-can-read-and-collect-the-commits-it-gets
  (with-redefs [delta/max-commits 16]
    (with-db* {:index-config {:branching-factor 16 :diff-buf-size 64}}
      (fn [conn cfg]
        (fill! @conn)
        (checkpoint! @conn)
        ;; A branch whose head is the checkpoint itself, on which the other builds.
        (v/branch! @conn :main :at-checkpoint)
        (d/transact @conn (mapv (fn [i] {:db/id (+ first-id 3000 i) :n i}) (range 40)))
        (d/transact @conn [{:db/ident :later :db/valueType :db.type/long :db/cardinality :db.cardinality/one}])
        (while (not= 6 (:commits (:delta (record @conn)))) (small-writes! @conn 1))
        ;; It replaces leaves that the commits it builds on have.
        (d/transact @conn (mapv (fn [i] {:db/id (+ first-id 3000 i) :n (- i)}) (range 40)))
        (let [store (:store @@conn)
              was (content @@conn)
              other (content (v/branch-as-db store :at-checkpoint))
              gap (:gap (:delta (record @conn)))
              sent (set (async/<!! (walker/datahike-walk-fn store {:branches [:main :at-checkpoint]})))]
          (is (= 7 (:commits (:delta (record @conn)))))
          (is (= 2 (count gap)))
          ;; what the store of a replica holds after its first synchronisation
          (doseq [{:keys [key]} (k/keys store {:sync? true}) :when (not (sent key))]
            (k/dissoc store key {:sync? true}))
          (reopen! conn cfg)
          (is (= was (content @@conn)))
          (is (= other (content (v/branch-as-db (:store @@conn) :at-checkpoint))))
          (doseq [cid gap]
            (is (pos? (count (:eavt (content (v/commit-as-db (as-a-new-reader @(:wrapped-atom @conn)) cid)))))))
          (is (every? #(pos? (count (content %))) (<?? S (v/branch-history @conn))))
          (collect! @conn (Date. 0))
          (is (= was (content @@conn))))))))

(deftest a-collection-keeps-what-a-commit-builds-on
  (with-db* {:index-config {:branching-factor 16 :diff-buf-size 64}}
    (fn [conn cfg]
      (fill! @conn)
      (while (not= 7 (:commits (:delta (record @conn)))) (small-writes! @conn 1))
      (v/branch! @conn :main :other)
      (small-writes! @conn 4)
      (let [was (content @@conn)
            gap (:gap (:delta (record @conn)))
            other (content (v/branch-as-db (:store @@conn) :other))]
        (is (seq gap))
        (collect! @conn (Date.))
        (testing "with its trees, so that they can be read"
          (doseq [cid gap]
            (is (pos? (count (:eavt (content (v/commit-as-db (:store @@conn) cid))))))))
        (is (= other (content (v/branch-as-db (:store @@conn) :other))))
        (reopen! conn cfg)
        (is (= was (content @@conn)))
        (small-writes! @conn 60)
        (collect! @conn (Date.))
        (is (every? #(or (k/exists? (:store @@conn) % {:sync? true})) (delta/dependencies (record @conn :other))))
        (let [was (content @@conn)]
          (reopen! conn cfg)
          (is (= was (content @@conn))))))))

(deftest an-index-that-did-not-change-gets-its-root-at-a-checkpoint
  ;; `:s` is not in AVET, so between the two checkpoints its history changes once and then stays.
  (doseq [diff-buf-size [0 64], fail? [false true]]
    (testing (pr-str diff-buf-size fail?)
      (with-redefs [delta/max-commits 6]
        (with-db* {:index-config {:branching-factor 16 :diff-buf-size diff-buf-size}}
          (fn [conn cfg]
            (fill! @conn)
            (while (or (some? (:delta (record @conn)))) (small-writes! @conn 1))
            (d/transact @conn [{:db/id 17592186051001 :n 9999}])
            (let [step #(d/transact @conn [{:db/id 17592186051002 :s (str (random-uuid))}])
                  avet #(get-in (record @conn) [:indexes :temporal-avet 0])
                  held (avet)]
              (dotimes [_ 4] (step))
              (is (some? (:delta (record @conn))))
              (is (= held (avet)))
              (is (not (k/exists? (:store @@conn) held {:sync? true})))
              (when fail?
                ;; The checkpoint fails before anything is written. What the connection has
                ;; is the last commit, whose indexes must not name nodes that were never stored.
                (let [db @(:wrapped-atom @conn), was (content db)]
                  (with-redefs [k/assoc (fn [& _] (throw (ex-info "disk full" {})))
                                k/multi-assoc (fn [& _] (throw (ex-info "disk full" {})))]
                    (is (thrown? Exception (step))))
                  (forget-nodes! db)
                  (is (= was (content db))))
                (reopen! conn cfg))
              (step)
              (is (nil? (:delta (record @conn))))
              (is (k/exists? (:store @@conn) (avet) {:sync? true}))
              (let [was (content @@conn)]
                (collect! @conn (Date.))
                (reopen! conn cfg)
                (is (= was (content @@conn)))))))))))

(deftest roots-without-an-object-outlive-the-node-cache
  (with-db* {:index-config {:branching-factor 16 :diff-buf-size 64}}
    (fn [conn cfg]
      (fill! @conn)
      (small-writes! @conn 3)
      (let [check (fn [what]
                    (let [was (content (v/branch-as-db (:store @@conn) :main))]
                      (dotimes [_ 2]
                        (forget-nodes! @(:wrapped-atom @conn))
                        (is (= was (content @@conn)) what))))]
        (check "after a commit")
        (d/transact @conn [{:db/id first-id :s "leaves the history of AVET as it was"}])
        (check "after a commit that leaves an index as it was")
        (reopen! conn cfg)
        (check "after connecting")
        (small-writes! @conn 1)
        (check "after connecting and a commit")))))

(deftest a-change-to-a-record-is-found
  (with-db* {:index-config {:branching-factor 16 :diff-buf-size 64} :crypto-hash? true}
    (fn [conn cfg]
      (fill! @conn)
      (while (not= 7 (:commits (:delta (record @conn)))) (small-writes! @conn 1))
      (let [store (:store @@conn)
            {:keys [delta] :as head} (record @conn)
            status #(get-in (audit/verify-chain @@conn nil {:deep? true}) [:deep :status])
            cid (get-in head [:meta :datahike/commit-id])
            change (fn [record f] (update-in record [:delta :roots :eavt-root 1 :subtree-count] f))
            replace! (fn [cid record] (k/assoc store (keys/commit cid) record {:sync? true}))]
        (is (= :ok (status)))
        (testing "to its own"
          (replace! cid (assoc-in head [:delta :roots :eavt-root 1 :subtree-count] [0 1]))
          (is (= :mismatch (status)))
          (replace! cid head)
          (is (= :ok (status))))
        (testing "to one it builds on"
          (let [parent (peek (:gap delta)), old (record @conn parent)]
            (replace! parent (assoc-in old [:delta :roots :eavt-root 1 :salt] [0 (random-uuid)]))
            (reopen! conn cfg)
            ;; the salt of every root replaces the one before
            (is (= :ok (status)))
            (replace! parent (update-in old [:delta :roots :eavt-root 1] dissoc :slots))
            (is (contains? #{:datahike/invalid-commit-delta :mismatch}
                           (try (reopen! conn cfg) (status) (catch Exception e (:type (ex-data e))))))
            (replace! parent old)
            (reopen! conn cfg)
            (is (= :ok (status)))))))))

(deftest a-database-sent-to-a-peer-brings-the-roots-the-store-does-not-have
  (doseq [crypto? [false true]]
    (with-db* {:index-config {:branching-factor 16 :diff-buf-size 64} :crypto-hash? crypto?}
      (fn [conn cfg]
        (let [reg (cbor/registry)
              _ (fill! @conn)
              _ (small-writes! @conn 3)
              was (content @@conn)
              sent (boring/encode @@conn {:registry reg})
              report (boring/encode (d/transact @conn [{:db/id first-id :n 7}]) {:registry reg})
              ;; a later commit, so that no record holds the roots that were sent as its head
              _ (d/transact @conn [{:db/id first-id :n 8}])
              _ (reopen! conn cfg)
              store (:store @@conn)]
          (cbor/register-store! (:store cfg) store)
          (try
            (is (= was (content (boring/decode sent {:registry reg}))))
            (let [{:keys [db-before db-after]} (boring/decode report {:registry reg})
                  n #(:n (d/entity (dw/stored->db % store) first-id))]
              (is (= was (content (dw/stored->db db-before store))))
              (is (= 7 (n db-after))))
            (finally (cbor/unregister-store! (:store cfg)))))))))

(deftest a-force-branch-leaves-the-connection-as-it-is
  (with-db* {:index-config {:branching-factor 16 :diff-buf-size 64}}
    (fn [conn cfg]
      (fill! @conn)
      (small-writes! @conn 3)
      (let [db @@conn
            address #(datahike.index.audit/-merkle-root (:eavt db))
            before (address)
            was (content db)]
        (v/force-branch! db :copy #{(get-in db [:meta :datahike/commit-id])})
        (is (= before (address)))
        (is (nil? (:delta (record @conn :copy))))
        (is (= was (content (v/branch-as-db (:store db) :copy))))
        (small-writes! @conn 3)
        (reopen! conn (assoc cfg :branch :copy))
        (is (= was (content @@conn)))
        (small-writes! @conn 1)
        (is (some? (:delta (record @conn :copy))))))))

(deftest a-commit-builds-on-the-nodes-of-its-parent
  ;; Transactions go on while a commit is written. Every node one of them keeps has to be one
  ;; of the commit before it, else a collection in between can delete it.
  (with-redefs [delta/max-commits 3]
    (with-db* {:index-config {:branching-factor 8 :diff-buf-size 32}}
      (fn [conn cfg]
        (fill! @conn)
        (let [store (:store @@conn)
              closure (fn [cid]
                        (let [r (delta/resolve-roots store (k/get store [:commit cid] nil {:sync? true}) {:sync? true})]
                          (into #{} (mapcat (fn [[index-key root-key]]
                                              (di/-mark (cond-> (di/with-storage :datahike.index/persistent-set (get r index-key) (:storage store))
                                                          (get r root-key) (di/-seed-root! (get r root-key))))))
                                delta/index->root)))]
          ;; pairs that add a value and take it back leave a root without a trace of them
          (doseq [part (partition-all 10 (range 200))]
            (->> part
                 (mapv (fn [i] (d/transact! @conn (if (even? i)
                                                    [{:db/id (+ first-id 5000 i) :n (* 3 i)}]
                                                    [[:db/retractEntity (+ 4999 i)]]))))
                 (run! deref)))
          (let [commits (loop [cid (get-in @@conn [:meta :datahike/commit-id]) out ()]
                          (let [parent (first (get-in (k/get store [:commit cid] nil {:sync? true}) [:meta :datahike/parents]))]
                            (if (and (uuid? parent) (k/exists? store [:commit parent] {:sync? true}))
                              (recur parent (conj out cid))
                              (conj out cid))))
                written (into {} (map (juxt :key :last-write)) (k/keys store {:sync? true}))]
            (is (<= 20 (count commits)))
            (doseq [[parent child] (partition 2 1 commits)
                    :let [older (.getTime ^Date (get written (keys/commit parent)))
                          kept (closure parent)]
                    address (closure child)]
              ;; what is not of the parent must be new
              (when-not (or (contains? kept address) (nil? (get written address)))
                (is (<= older (.getTime ^Date (get written address))) [child address])))))))))

(deftest a-force-branch-leaves-the-record-of-a-commit-as-it-is
  ;; With :crypto-hash? the id is that of the content, so the same database with the same
  ;; parents is the same commit.
  (with-db* {:crypto-hash? true}
    (fn [conn cfg]
      (d/transact @conn [{:db/id first-id :n 1 :s "a"}])
      (small-writes! @conn 1)
      (let [db @@conn
            cid (get-in db [:meta :datahike/commit-id])
            before (record @conn cid)
            was (content db)]
        (is (some? (:delta before)))
        (small-writes! @conn 1)
        (v/force-branch! db :copy (get-in db [:meta :datahike/parents]))
        (is (= (:delta before) (:delta (record @conn cid))))
        (is (= cid (get-in (record @conn :copy) [:meta :datahike/commit-id])))
        (let [now (content @@conn)]
          (reopen! conn cfg)
          (is (= now (content @@conn)))
          (is (= was (content (v/branch-as-db (:store @@conn) :copy)))))
        (testing "the head is that of the new branch, which can be connected to and written"
          (let [copy (d/connect (assoc cfg :branch :copy))]
            (try
              (is (= was (content @copy)))
              (small-writes! copy 2)
              (finally (d/release copy)))))))))

(deftest nothing-builds-on-a-flush-that-was-not-published
  ;; The head is written again, as it is, while a checkpoint is under way. So the checkpoint
  ;; is rejected, and the connection still has the database it had before.
  (with-db* {:index-config {:branching-factor 16 :diff-buf-size 256}
             :writer {:backend :self :writer-ownership :shared}}
    (fn [conn cfg]
      (fill! @conn)
      ;; enough for branches in the history, and for changes that its roots hold
      (small-writes! @conn 60)
      (let [store (:store @@conn)
            all-keys #(into #{} (map :key) (k/keys store {:sync? true}))
            before (all-keys)
            commit! dw/commit!
            attempts (atom 0)]
        (with-redefs [delta/max-commits 1
                      dw/commit! (fn [db parents sync? cid revision flushed]
                                   (let [first? (= 1 (swap! attempts inc))
                                         result (commit! db parents sync? cid revision
                                                         (fn [db]
                                                           (flushed db)
                                                           (when first?
                                                             (k/assoc store [:branch :main] (k/get store [:branch :main] nil {:sync? true}) {:sync? true}))))]
                                     (async/go
                                       (let [r (async/<! result)]
                                         (when first?
                                           (is (instance? Throwable r))
                                           ;; as a collection may do
                                           (doseq [key (remove before (all-keys))]
                                             (k/dissoc store key {:sync? true})))
                                         r))))]
          ;; does not change the history
          (d/transact @conn [{:db/id 17592186055000 :n 5000}]))
        (is (= 2 @attempts)))
      (let [now (content @@conn)]
        (reopen! conn cfg)
        (is (= now (content @@conn)))))))

(deftest reading-a-database-from-a-peer-does-not-change-what-the-writer-knows
  (with-db* {:index-config {:branching-factor 16 :diff-buf-size 64}}
    (fn [conn cfg]
      (let [reg (cbor/registry), store (:store @@conn)]
        (fill! @conn)
        (small-writes! @conn 2)
        (cbor/register-store! (:store cfg) store)
        (try
          (is (= (content @@conn)
                 (content (boring/decode (boring/encode @@conn {:registry reg}) {:registry reg}))))
          (finally (cbor/unregister-store! (:store cfg))))
        (small-writes! @conn 1)
        (doseq [address (vals (get-in (record @conn) [:delta :base]))]
          (is (k/exists? store address {:sync? true})))
        (let [was (content @@conn)]
          (reopen! conn cfg)
          (is (= was (content @@conn))))))))

(deftest a-pin-keeps-the-commits-it-builds-on-and-none-before
  (with-redefs [delta/max-commits 4]
    (with-db* {:index-config {:branching-factor 16 :diff-buf-size 64}}
      (fn [conn cfg]
        (fill! @conn)
        (small-writes! @conn 5)
        (while (not= 3 (:commits (:delta (record @conn)))) (small-writes! @conn 1))
        (let [store (:store @@conn)
              {:keys [delta meta]} (record @conn)
              cid (:datahike/commit-id meta)
              parent #(first (get-in (record @conn %) [:meta :datahike/parents]))
              skipped (parent (first (:gap delta)))
              checkpoint (parent skipped)
              older (first (get-in (record @conn checkpoint) [:meta :datahike/parents]))
              was (content @@conn)
              id (<?? S (roots/pin! @@conn {}))
              there? #(k/exists? store % {:sync? true})]
          (is (= [true true true] (mapv (comp there? keys/commit) [skipped checkpoint older])))
          (Thread/sleep 5)
          (small-writes! @conn 20)
          (collect! @conn (Date.))
          (is (every? there? (delta/dependencies {:delta delta})))
          (is (= was (content (v/commit-as-db store cid))))
          (is (= [false false false] (mapv (comp there? keys/commit) [skipped checkpoint older])))
          (<?? S (roots/release! @@conn id))
          (collect! @conn (Date.))
          (is (not-any? (comp there? keys/commit) (:gap delta))))))))

(deftest a-checkpoint-leaves-older-databases-as-they-are
  (with-redefs [delta/max-commits 6]
    (with-db* {:index-config {:branching-factor 16 :diff-buf-size 64}}
      (fn [conn _cfg]
        (fill! @conn)
        (while (some? (:delta (record @conn))) (small-writes! @conn 1))
        (d/transact @conn [{:db/id 17592186051001 :n 9999}])
        (let [db @@conn
              state #(mapv (fn [k] (let [index ^PersistentSortedSet (get db k)]
                                     [(.-_address index) (System/identityHashCode (.-_root index))]))
                           indexes)
              before (state), was (content db)]
          ;; AVET and its history do not change any more, the checkpoint writes new nodes for them
          (while (some? (:delta (record @conn)))
            (d/transact @conn [{:db/id 17592186051002 :s (str (random-uuid))}]))
          (is (= before (state)))
          (is (= was (content db)))
          (is (not= (.-_address ^PersistentSortedSet (:avet db))
                    (.-_address ^PersistentSortedSet (:avet @@conn))))
          (is (= (seq (:temporal-avet db)) (seq (:temporal-avet @@conn)))))))))
