(ns datahike.test.store-compressor-test
  "New databases compress with zstd where their store can, the choice is made
  once at creation and adopted on every connect, and a compressor the caller
  names wins. Assertions read the compressor byte of the blob headers on disk,
  which is what a later reader dispatches on."
  (:require [clojure.test :refer [deftest testing is]]
            [datahike.api :as d]
            [datahike.store :as ds])
  (:import [java.io File FileInputStream]))

(defn- fresh-dir [n]
  (let [d (str (System/getProperty "java.io.tmpdir") "/datahike-compressor-" n)]
    (when (.exists (File. d))
      (run! #(.delete ^File %) (reverse (file-seq (File. d)))))
    d))

(defn- compressor-bytes
  "File name -> compressor byte of every blob under `dir`."
  [dir]
  (into {}
        (for [^File f (file-seq (File. dir))
              :when (and (.isFile f) (.endsWith (.getName f) ".ksv"))]
          (with-open [in (FileInputStream. f)]
            (let [b (byte-array 4)]
              (.read in b)
              [(.getName f) (bit-and (aget b 2) 0xff)])))))

(defn- file-config
  ([dir] (file-config dir {}))
  ([dir store-extra]
   {:store (merge {:backend :file :path dir :id (random-uuid)} store-extra)
    :schema-flexibility :read
    :keep-history? true}))

(defn- write-some! [conn n]
  (d/transact conn (vec (for [i (range n)] {:name (str "n" i) :age i}))))

(defn- new-blob-bytes
  "The compressor bytes of the blobs `f` writes under `dir`."
  [dir f]
  (let [before (set (keys (compressor-bytes dir)))]
    (f)
    (set (vals (apply dissoc (compressor-bytes dir) before)))))

(defn- stored-compressor [conn]
  (get-in @conn [:config :store :config :encoding :compressor]))

(deftest new-databases-compress-with-zstd
  (let [dir (fresh-dir "new")
        cfg (file-config dir)]
    (d/create-database cfg)
    (testing "everything the creation wrote is zstd"
      (is (= #{2} (set (vals (compressor-bytes dir))))))
    (let [conn (d/connect cfg)]
      (testing "the choice is recorded with the database"
        (is (= {:type :zstd} (stored-compressor conn))))
      (testing "transactions write zstd"
        (is (= #{2} (new-blob-bytes dir #(write-some! conn 50)))))
      (d/release conn))
    (testing "a later connect with the same config, which names no compressor,
              adopts the database's"
      (let [conn (d/connect cfg)]
        (is (= #{2} (new-blob-bytes dir #(write-some! conn 50))))
        (is (= 100 (count (d/q '[:find ?e :where [?e :name _]] @conn))))
        (d/release conn)))
    (d/delete-database cfg)))

(deftest a-compressor-the-caller-names-wins
  (testing "at creation"
    (doseq [[type byte] [[:lz4 1] [:none 0]]]
      (let [dir (fresh-dir (name type))
            cfg (file-config dir {:config {:encoding {:compressor {:type type}}}})]
        (d/create-database cfg)
        (let [conn (d/connect cfg)]
          (is (= {:type type} (stored-compressor conn)))
          (is (= #{byte} (new-blob-bytes dir #(write-some! conn 20))) (str type))
          (d/release conn))
        (testing "and on a connect that names none"
          (let [conn (d/connect (update cfg :store dissoc :config))]
            (is (= #{byte} (new-blob-bytes dir #(write-some! conn 20))) (str type))
            (d/release conn)))
        (d/delete-database cfg))))
  (testing "on a connect naming another one: new values use it, all stay readable"
    (let [dir (fresh-dir "switch")
          cfg (file-config dir)]
      (d/create-database cfg)
      (let [conn (d/connect cfg)]
        (write-some! conn 20)
        (d/release conn))
      (let [conn (d/connect (assoc-in cfg [:store :config] {:encoding {:compressor {:type :lz4}}}))]
        (is (= #{1} (new-blob-bytes dir #(write-some! conn 20))))
        (d/release conn))
      (let [conn (d/connect cfg)]
        (is (= #{0 1 2} (conj (set (vals (compressor-bytes dir))) 0)))
        (is (= 40 (count (d/q '[:find ?e :where [?e :name _]] @conn))))
        (d/release conn))
      (d/delete-database cfg))))

(deftest databases-without-a-recorded-compressor-stay-uncompressed
  (testing "a database created before the default (simulated by disabling it)
            records none and keeps writing uncompressed"
    (let [dir (fresh-dir "legacy")
          cfg (file-config dir)]
      (with-redefs [datahike.store/default-compressor nil]
        (d/create-database cfg))
      (let [conn (d/connect cfg)]
        (is (nil? (stored-compressor conn)))
        (is (= #{0} (new-blob-bytes dir #(write-some! conn 20))))
        (d/release conn))
      (d/delete-database cfg))))

(deftest stores-that-do-not-compress
  (testing "a memory store keeps values as they are, so nothing is recorded"
    (let [cfg {:store {:backend :memory :id (random-uuid)} :schema-flexibility :read}]
      (d/create-database cfg)
      (let [conn (d/connect cfg)]
        (is (nil? (stored-compressor conn)))
        (write-some! conn 10)
        (is (= 10 (count (d/q '[:find ?e :where [?e :name _]] @conn))))
        (d/release conn))
      (d/delete-database cfg))))

(deftest tiered-stores-compress-their-backend
  (let [dir (fresh-dir "tiered")
        id (random-uuid)
        cfg {:store {:backend :tiered :id id
                     :frontend-config {:backend :memory :id id}
                     :backend-config {:backend :file :path dir :id id}}
             :schema-flexibility :read}]
    (d/create-database cfg)
    (let [conn (d/connect cfg)]
      (is (= {:type :zstd} (stored-compressor conn)))
      (is (= #{2} (new-blob-bytes dir #(write-some! conn 20))))
      (d/release conn))
    (let [conn (d/connect cfg)]
      (is (= #{2} (new-blob-bytes dir #(write-some! conn 20))))
      (is (= 40 (count (d/q '[:find ?e :where [?e :name _]] @conn))))
      (d/release conn))
    (d/delete-database cfg)))

(deftest a-compressor-named-for-one-tier-wins
  (testing "no default is added over a tier's own choice, at creation or on connect"
    (let [dir (fresh-dir "tier-none")
          id (random-uuid)
          cfg {:store {:backend :tiered :id id
                       :frontend-config {:backend :memory :id id}
                       :backend-config {:backend :file :path dir :id id
                                        :config {:encoding {:compressor {:type :none}}}}}
               :schema-flexibility :read}]
      (d/create-database cfg)
      (is (= #{0} (set (vals (compressor-bytes dir)))))
      (let [conn (d/connect cfg)]
        (is (nil? (stored-compressor conn)) "nothing recorded at the top level")
        (is (= #{0} (new-blob-bytes dir #(write-some! conn 20))))
        (d/release conn))
      (d/delete-database cfg))))

(deftest adopting-the-compressor-readies-the-store-once
  (testing "a connect to a database created with zstd populates a tiered
            frontend once, not again after adopting the compressor"
    (let [dir (fresh-dir "tiered-once")
          id (random-uuid)
          cfg {:store {:backend :tiered :id id
                       :frontend-config {:backend :memory :id id}
                       :backend-config {:backend :file :path dir :id id}}
               :schema-flexibility :read}
          _ (d/create-database cfg)
          readied (atom 0)
          ready-store ds/ready-store]
      (with-redefs [ds/ready-store (fn [store-config store]
                                     (when (= :tiered (:backend store-config))
                                       (swap! readied inc))
                                     (ready-store store-config store))]
        (let [conn (d/connect cfg)]
          (is (= 1 @readied))
          (is (= {:type :zstd} (stored-compressor conn)))
          (is (= #{2} (new-blob-bytes dir #(write-some! conn 20))))
          (d/release conn)))
      (d/delete-database cfg))))
