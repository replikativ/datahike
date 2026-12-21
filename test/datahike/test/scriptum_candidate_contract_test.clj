(ns datahike.test.scriptum-candidate-contract-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datahike.datom :as datom]
   [datahike.index.entity-set :as es]
   [datahike.index.secondary :as sec]
   [datahike.index.secondary.scriptum]
   [datahike.test.scratch :as scratch]
   [scriptum.core :as sc]))

(clojure.test/use-fixtures :each scratch/fixture)

(defn- add-docs!
  [index docs]
  (doseq [[eid value] docs]
    (sec/-transact! index
                    {:datom (datom/datom eid :doc/body value)
                     :added? true})))

(defn- error-data
  [f]
  (try
    (f)
    nil
    (catch clojure.lang.ExceptionInfo failure
      (ex-data failure))))

(deftest transient-scriptum-filters-before-top-n
  (testing "the mutable generation never drops a late allowed entity after LIMIT"
    (let [index (sec/create-index :scriptum
                                  {:attrs #{:doc/body}
                                   :path (scratch/path "scriptum-transient-filter-")}
                                  nil)
          transient-index (sec/-as-transient index)
          entity-filter (es/entity-bitset-from-longs [3])]
      (try
        (add-docs! transient-index
                   [[1 "common token"]
                    [2 "common token"]
                    [3 "common token"]])
        (is (= [3]
               (vec
                (es/entity-bitset-seq
                 (sec/-search transient-index
                              {:query "common" :field :value :limit 1}
                              entity-filter)))))
        (is (= [3]
               (mapv :entity-id
                     (sec/-slice-ordered transient-index
                                         {:query "common" :field :value}
                                         entity-filter nil :desc 1))))
        (finally
          (sec/-abort-transient! transient-index)
          (.close ^java.io.Closeable index))))))

(deftest persistent-scriptum-cursors-bind-query-and-entity-filter
  (let [index (sec/create-index :scriptum
                                {:attrs #{:doc/body}
                                 :path (scratch/path "scriptum-cursor-identity-")}
                                nil)
        transient-index (sec/-as-transient index)]
    (try
      (add-docs! transient-index
                 [[1 "common one"]
                  [2 "common two"]
                  [3 "common three"]])
      (let [persistent-index (sec/-persistent! transient-index)]
        (try
          (testing "the actual query is checked even when a caller label is reused"
            (let [page (sec/-candidate-page
                        persistent-index
                        {:query "common" :field :value :query-id :stable}
                        nil {:limit 1})]
              (is (= :scriptum/continuation-mismatch
                     (:type
                      (error-data
                       #(sec/-candidate-page
                         persistent-index
                         {:query "one" :field :value :query-id :stable}
                         nil
                         {:limit 1 :continuation (:continuation page)})))))))
          (testing "an entity set is part of cursor identity before collection"
            (let [filter-a (es/entity-bitset-from-longs [1 2])
                  page (sec/-candidate-page
                        persistent-index
                        {:query "common" :field :value :query-id :stable}
                        filter-a {:limit 1})
                  resumed (sec/-candidate-page
                           persistent-index
                           {:query "common" :field :value :query-id :stable}
                           (es/entity-bitset-from-longs [1 2])
                           {:limit 1 :continuation (:continuation page)})]
              (is (= [2] (mapv :entity-id (:candidates resumed)))
                  "an equivalent reconstructed filter resumes")
              (is (= :scriptum/continuation-mismatch
                     (:type
                      (error-data
                       #(sec/-candidate-page
                         persistent-index
                         {:query "common" :field :value :query-id :stable}
                         (es/entity-bitset-from-longs [2 3])
                         {:limit 1 :continuation (:continuation page)})))))))
          (finally
            (.close ^java.io.Closeable persistent-index))))
      (finally
        (sec/-abort-transient! transient-index)
        (.close ^java.io.Closeable index)))))

(deftest ranked-pages-preserve-filtered-score-order
  (with-open [index (sec/create-index :scriptum
                                      {:attrs #{:doc/body}
                                       :path (scratch/path "scriptum-ranked-")} nil)]
    (let [builder (sec/-as-transient index)
          spec {:query "common" :field :value :scriptum/options {:order :score}}
          eligible (es/entity-bitset-from-longs [1 2 3])]
      (try
        (is (= :none (:ordering (sec/-candidate-page index spec nil {:limit 1}))))
        (add-docs! builder [[1 "common with several other words"]
                            [2 "common"] [3 "common"] [4 "common"]])
        (with-open [idx (sec/-persistent! builder)]
          (let [read-page (fn [query after]
                            (sec/-candidate-page idx query eligible {:limit 1 :continuation after}))
                plain (dissoc spec :scriptum/options)
                unordered (read-page plain nil)
                first-page (read-page spec nil)
                second-page (read-page spec (:continuation first-page))
                last-page (read-page spec (:continuation second-page))
                pages (sec/validate-candidate-scan [first-page second-page last-page])
                hits (mapcat :candidates pages)
                reference (sec/-slice-ordered idx spec eligible nil :desc 10)]
            (is (= :other (:order (error-data #(read-page (assoc-in spec [:scriptum/options :order] :other) nil)))))
            (testing "forward native options, preserve adapter fields and use the returned order"
              (let [native sc/candidate-page
                    request (update spec :scriptum/options assoc
                                    :extension true :page-size 100 :after :invalid
                                    :fields [] :query-id :invalid)]
                (with-redefs [sc/candidate-page
                              (fn [snapshot query opts]
                                (is (true? (:extension opts)))
                                (is (not= :invalid (:query-id opts)))
                                (assoc (native snapshot query opts) :ordering :unknown))]
                  (let [page (read-page request nil)]
                    (is (= (:candidates first-page) (:candidates page)))
                    (is (= :none (:ordering page)))))))
            (is (= :none (:ordering unordered)))
            (is (= 1 (-> unordered :candidates first :entity-id)))
            (is (every? #(= [:exact :complete :recheck]
                            ((juxt :ordering :recall :precision) %)) pages))
            (is (= [2 3 1] (mapv :entity-id hits)))
            (is (> (:score (first hits)) (:score (last hits))))
            (is (= (mapv (juxt :entity-id :score) reference)
                   (mapv (juxt :entity-id :score) hits)))
            (is (= :scriptum/continuation-mismatch
                   (:type (error-data #(read-page plain (:continuation first-page))))))
            (is (= :scriptum/continuation-mismatch
                   (:type (error-data #(read-page spec (:continuation unordered))))))))
        (finally (sec/-abort-transient! builder))))))
