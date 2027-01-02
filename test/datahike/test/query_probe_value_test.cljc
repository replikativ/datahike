(ns datahike.test.query-probe-value-test
  (:require
   #?(:clj [clojure.test :refer [deftest is testing]]
      :cljs [cljs.test :refer-macros [deftest is testing]])
   [datahike.api :as d]
   #?(:clj [datahike.array :as arr])
   [datahike.db :as db]
   [datahike.query :as q]))

(defn- bytes-value [n]
  #?(:clj (byte-array [n (inc n)])
     :cljs (js/Int8Array. #js [n (inc n)])))

(defn- floats-value [n]
  #?(:clj (float-array [n (inc n)])
     :cljs (js/Float32Array. #js [n (inc n)])))

(defn- doubles-value [n]
  #?(:clj (double-array [n (inc n)])
     :cljs (js/Float64Array. #js [n (inc n)])))

(def value-makers
  [[:number identity]
   [:string #(str "bucket-" %)]
   [:keyword #(keyword (str "bucket-" %))]
   [:symbol #(symbol (str "bucket-" %))]
   [:vector #(vector % (inc %))]
   [:bytes bytes-value]
   [:floats floats-value]
   [:doubles doubles-value]])

(deftest direct-probe-maps-group-equal-values-from-separate-datoms
  (doseq [[kind make-value] value-makers]
    (testing (name kind)
      (let [source (d/db-with (db/empty-db)
                              [[:db/add 17592186050001 :bucket (make-value 1)]
                               [:db/add 17592186050002 :bucket (make-value 1)]
                               [:db/add 17592186050003 :bucket (make-value 2)]
                               [:db/add 17592186050004 :bucket (make-value 2)]])
            query '[:find ?a ?b :where [?a :bucket ?v] [?b :bucket ?v]]
            expected #{[17592186050001 17592186050001] [17592186050001 17592186050002] [17592186050002 17592186050001] [17592186050002 17592186050002]
                       [17592186050003 17592186050003] [17592186050003 17592186050004] [17592186050004 17592186050003] [17592186050004 17592186050004]}]
        (doseq [legacy? [false true]]
          (binding [q/*disable-planner* legacy? q/*query-result-cache?* false]
            (is (= expected (d/q query source)))))))))

(deftest direct-probe-sets-match-equal-values-from-another-group
  (doseq [[kind make-value] value-makers]
    (testing (name kind)
      (let [source (d/db-with (db/empty-db)
                              [[:db/add 17592186050001 :left (make-value 1)]
                               [:db/add 17592186050002 :left (make-value 1)]
                               [:db/add 17592186050010 :right (make-value 1)]
                               [:db/add 17592186050011 :right (make-value 1)]
                               [:db/add 17592186050012 :right (make-value 2)]])
            query '[:find ?b :where [?a :left ?v] [?b :right ?v]]]
        (doseq [legacy? [false true]]
          (binding [q/*disable-planner* legacy? q/*query-result-cache?* false]
            (is (= #{[17592186050010] [17592186050011]} (d/q query source)))))))))

#?(:clj
   (deftest native-probe-keys-preserve-equivalence
     (let [values [(byte 1) (short 1) (int 1) (long 1) 1N (biginteger 1)
                   (double 1) (float 1) 1.0M 1.00M 1/2 0.0 -0.0 0M 0.00M
                   [1N] [(int 1)] (list 1) [1.0M] [1.00M] [0.0] [-0.0] (dec' Long/MIN_VALUE)
                   Long/MIN_VALUE (bigint Long/MIN_VALUE) Long/MAX_VALUE
                   (bigint Long/MAX_VALUE) (inc' Long/MAX_VALUE)
                   (biginteger (inc' Long/MAX_VALUE))]]
       (doseq [x values y values]
         (let [members (doto (java.util.HashSet.) (.add (arr/native-key x)))]
           (is (= (= x y) (.contains members (arr/native-key y)))
               (pr-str [x (type x) y (type y)])))))))

#?(:clj
   (deftest mixed-number-probes-propagate-producer-rows
     (let [db (d/db-with (db/empty-db)
                         [[:db/add 17592186050001 :left (int 23)]
                          [:db/add 17592186050002 :left (long 23)]
                          [:db/add 17592186050010 :right (long 23)]
                          [:db/add 17592186050011 :right (int 24)]])
           query '[:find ?left ?right :where [?left :left ?x] [?right :right ?x]]]
       (doseq [legacy? [false true]]
         (binding [q/*disable-planner* legacy? q/*query-result-cache?* false]
           (is (= #{[17592186050001 17592186050010] [17592186050002 17592186050010]} (d/q query db))))))))

#?(:clj
   (deftest equal-numbers-of-other-forms-join
     (doseq [[a b] [[2.5M 2.50M] [0.0 -0.0] [1.0 (float 1.0)] [[1.0M] [1.00M]]]
             relational? [false true]
             query '[[:find ?a ?b :where [?a :w ?x] [?b :w ?x]]
                     [:find ?a ?b :where [?a :w ?x] [?a :k ?k] [?b :w ?x] [?b :k ?l]]
                     [:find ?a ?b :where [?a :w ?x] [?b :w ?x] [(<= 0 ?a ?b 17592186050002)] (or-join [?a ?b] [(<= ?a ?b)] [(< ?b ?a)])]]
             :let [db (d/db-with (db/empty-db) [{:db/id 17592186050001 :w a :k 1} {:db/id 17592186050002 :w b :k 2}])]]
       (binding [q/*disable-planner* relational? q/*query-result-cache?* false]
         (is (= (if (some #{'(<= 0 ?a ?b 17592186050002)} (tree-seq coll? seq query)) #{[17592186050001 17592186050001] [17592186050001 17592186050002] [17592186050002 17592186050002]} #{[17592186050001 17592186050001] [17592186050001 17592186050002] [17592186050002 17592186050001] [17592186050002 17592186050002]})
                (d/q query db))
             (pr-str a b relational? query))))
     (testing "rows that are only equal are not left out before a function sees them"
       (let [db (d/db-with (db/empty-db) [{:db/id 17592186050001 :w 2.5M :g 1} {:db/id 17592186050002 :w 2.50M :g 1} {:db/id 17592186050003 :h 1} {:db/id 17592186050004 :h 1}])]
         (doseq [relational? [false true]]
           (binding [q/*disable-planner* relational? q/*query-result-cache?* false]
             (is (= #{["2.5"] ["2.50"]}
                    (d/q '[:find ?s :where [?a :w ?w] [?a :g ?g] [?o :h ?g] [(str ?w) ?s]] db)))))))))

(deftest prepared-non-point-programs-fall-back-to-the-direct-join
  (let [source (d/db-with (db/empty-db)
                          [{:db/id 17592186050001 :bucket :shared}
                           {:db/id 17592186050002 :bucket :shared}
                           {:db/id 17592186050003 :bucket :other}])
        query '[:find ?a ?b :in $ ?value
                :where [?a :bucket ?value] [?b :bucket ?value]]]
    (binding [q/*disable-planner* false
              q/*query-result-cache?* false]
      (is (= #{[17592186050001 17592186050001] [17592186050001 17592186050002] [17592186050002 17592186050001] [17592186050002 17592186050002]} (d/q query source :shared)))
      (is (= #{[17592186050003 17592186050003]} (d/q query source :other)))
      (is (= #{} (d/q query source :absent)))
      (is (= #{[17592186050001 17592186050001] [17592186050001 17592186050002] [17592186050002 17592186050001] [17592186050002 17592186050002]} (d/q query source :shared))))))
