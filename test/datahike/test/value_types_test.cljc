(ns datahike.test.value-types-test
  "An attribute stores one representation of its type."
  (:require #?(:cljs [cljs.test :refer-macros [deftest is testing]]
               :clj  [clojure.test :refer [deftest is testing]])
            #?(:clj [datahike.json :as json])
            #?(:clj [jsonista.core :as j])
            [datahike.datom :as datom]
            [datahike.migrate.cbor :as mcbor]
            [datahike.schema :as ds]
            [datahike.time :as time]
            [datahike.value :as value]
            [datahike.api :as d]
            #?(:clj [datahike.migrate])
            #?(:cljs [fress.impl.bigdec :as fbd])))

(deftest float-attributes-refuse-what-a-float-cannot-hold
  (is (= 0.5 #?(:clj (double (ds/conform-value :db.type/float 0.5))
                :cljs (ds/conform-value :db.type/float 0.5))))
  (is (nil? (ds/conform-value :db.type/float 0.1)))
  (is (nil? (ds/conform-value :db.type/float 1e300))))

#?(:clj
   (deftest conversions
     (doseq [[value-type v expected]
             [[:db.type/long   (int 5) 5]
              [:db.type/long   5N 5]
              [:db.type/long   9223372036854775808N nil]
              [:db.type/long   1.0 nil]
              [:db.type/double (float 0.5) 0.5]
              [:db.type/double 7 7.0]
              [:db.type/double 9007199254740993 nil]
              [:db.type/double 1M nil]
              [:db.type/float  0.5 (float 0.5)]
              [:db.type/float  ##Inf Float/POSITIVE_INFINITY]
              [:db.type/float  16777217 nil]
              [:db.type/bigint 5 5N]
              [:db.type/bigint (biginteger 5) 5N]
              [:db.type/bigdec 5 5M]
              [:db.type/bigdec 1.10M 1.10M]
              [:db.type/bigdec 0.5 nil]
              [:db.type/number (int 5) 5]
              [:db.type/number 0.1 0.1]
              [:db.type/number 1/3 1/3]
              [:db.type/boolean false false]
              [:db.type/string 5 nil]]]
       (testing [value-type v]
         (let [stored (ds/conform-value value-type v)]
           (is (= expected stored))
           (is (= (class expected) (class stored))))))
     (is (Float/isNaN (ds/conform-value :db.type/float ##NaN)))
     (is (= "-0.0" (str (ds/conform-value :db.type/float -0.0))))))

#?(:clj
   (deftest every-operation-stores-and-finds-the-declared-representation
     (let [cfg  {:store {:backend :memory :id (random-uuid)} :schema-flexibility :write}
           _    (d/create-database cfg)
           conn (d/connect cfg)
           v    (fn [e a] (get (d/pull @conn [a] e) a))]
       (try
         (d/transact conn [{:db/ident :x/name :db/valueType :db.type/string
                            :db/cardinality :db.cardinality/one}
                           {:db/ident :x/double :db/valueType :db.type/double
                            :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                           {:db/ident :x/floats :db/valueType :db.type/float
                            :db/cardinality :db.cardinality/many}
                           {:db/ident :x/pair :db/valueType :db.type/tuple
                            :db/tupleTypes [:db.type/double :db.type/bigint]
                            :db/cardinality :db.cardinality/one :db/index true}
                           {:db/ident :x/point :db/valueType :db.type/tuple
                            :db/tupleType :db.type/float
                            :db/cardinality :db.cardinality/one}
                           {:db/ident :x/big :db/valueType :db.type/bigint
                            :db/cardinality :db.cardinality/one}])
         (d/transact conn [{:db/id 17592186055000 :x/double 7 :x/floats [0.5 (float 0.25)] :x/big 1}])
         (is (instance? Double (v 17592186055000 :x/double)))
         (is (every? #(instance? Float %) (v 17592186055000 :x/floats)))
         (is (instance? clojure.lang.BigInt (v 17592186055000 :x/big)))
         (testing "an upsert finds the entity by an equal number"
           (d/transact conn [{:x/double (float 7.0) :x/name "seven"}])
           (is (= "seven" (v 17592186055000 :x/name))))
         (testing "the same value again changes nothing"
           (is (= 1 (count (:tx-data (d/transact conn [{:db/id 17592186055000 :x/big (int 1)}]))))))
         (testing "compare-and-swap and retraction"
           (d/transact conn [[:db/cas 17592186055000 :x/big (int 1) 2]])
           (is (= 2N (v 17592186055000 :x/big)))
           (d/transact conn [[:db/retract 17592186055000 :x/floats 0.5]])
           (is (= [(float 0.25)] (v 17592186055000 :x/floats))))
         (testing "slots of a tuple"
           (d/transact conn [{:db/id 17592186055000 :x/pair [1 2] :x/point [0.5 1]}])
           (is (= [Double clojure.lang.BigInt] (map class (v 17592186055000 :x/pair))))
           (is (= [Float Float] (map class (v 17592186055000 :x/point))))
           (is (= 1 (count (d/datoms @conn :avet :x/pair [1.0 2N]))))
           (is (thrown? Exception (d/transact conn [{:db/id 17592186055000 :x/point [0.5 0.1]}])))
           (is (thrown? Exception (d/transact conn [{:db/id 17592186055000 :x/pair [1.0 2.5]}]))))
         (testing "slots of a vector of primitives"
           (d/transact conn [{:db/id 17592186055000 :x/pair (vector-of :long 3 4)}])
           (is (= [Double clojure.lang.BigInt] (map class (v 17592186055000 :x/pair)))))
         (testing "compare-and-swap of a tuple"
           (d/transact conn [[:db/cas 17592186055000 :x/pair [3 4] [5 6]]])
           (is (= [5.0 6N] (v 17592186055000 :x/pair))))
         (testing "a refused value says what to do"
           (is (thrown-with-msg? Exception #"declare the attribute :db.type/double"
                                 (d/transact conn [{:db/id 17592186055000 :x/floats 0.1}]))))
         (finally (d/release conn) (d/delete-database cfg))))))

#?(:clj
   (deftest time-types
     (let [cfg    {:store {:backend :memory :id (random-uuid)} :schema-flexibility :write}
           _      (d/create-database cfg)
           conn   (d/connect cfg)
           moment (java.time.Instant/parse "2026-12-26T10:00:00.123456Z")
           whole  (java.time.Instant/parse "2026-12-26T10:00:00Z")
           date   #inst "2026-12-26T10:00:00Z"
           day    (java.time.LocalDate/parse "2026-12-26")
           find   (fn [q & in] (set (apply d/q (into '[:find [?e ...] :in] q) @conn in)))]
       (try
         (d/transact conn [{:db/ident :t/instant :db/valueType :db.type/instant
                            :db/cardinality :db.cardinality/one :db/index true}
                           {:db/ident :t/stamp :db/valueType :db.type/timestamp
                            :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                           {:db/ident :t/day :db/valueType :db.type/date
                            :db/cardinality :db.cardinality/one :db/index true}])
         (d/transact conn [{:db/id 17592186055000 :t/stamp moment :t/day day :t/instant date}
                           {:db/id 17592186055001 :t/stamp date :t/instant whole}])
         (testing "stored as declared"
           (is (= {:t/stamp moment :t/day day :t/instant date}
                  (d/pull @conn [:t/stamp :t/day :t/instant] 17592186055000)))
           (is (= {:t/stamp whole :t/instant date} (d/pull @conn [:t/stamp :t/instant] 17592186055001))))
         (testing "refused"
           (is (thrown? Exception (d/transact conn [{:db/id 17592186055002 :t/instant moment}])))
           (is (thrown? Exception (d/transact conn [{:db/id 17592186055002 :t/day date}])))
           (is (thrown? Exception (d/transact conn [{:db/id 17592186055002 :t/stamp day}]))))
         (testing "an input of the declared type"
           (is (= #{17592186055001} (find '[$ ?t :where [?e :t/stamp ?t]] whole)))
           (is (= #{17592186055000 17592186055001} (find '[$ ?t :where [?e :t/instant ?t]] date)))
           (is (= #{} (find '[$ ?t :where [?e :t/instant ?t]] moment)))
           (is (= #{17592186055000} (find '[$ ?t :where [?e :t/day ?t]] day))))
         (testing "ranges order by time, whatever the class"
           (doseq [at [date whole]]
             (is (= #{17592186055000} (find '[$ ?at :where [?e :t/stamp ?t] [(> ?t ?at)]] at)))
             (is (= #{17592186055000 17592186055001} (find '[$ ?at :where [?e :t/stamp ?t] [(>= ?t ?at)]] at)))
             (is (= #{17592186055001} (find '[$ ?at :where [?e :t/stamp ?t] [(<= ?t ?at)]] at)))
             (is (= #{} (find '[$ ?at :where [?e :t/stamp ?t] [(< ?t ?at)]] at)))
             (is (= #{} (find '[$ ?at :where [?e :t/instant ?t] [(> ?t ?at)]] at)))
             (is (= #{17592186055000 17592186055001} (find '[$ ?at :where [?e :t/instant ?t] [(<= ?t ?at)]] at)))))
         (testing "indexes and lookup refs"
           (is (= [17592186055001] (map :e (d/datoms @conn :avet :t/stamp date))))
           (is (= [17592186055001 17592186055000] (map :e (d/index-range @conn {:attrid :t/stamp :start date :end moment}))))
           (is (= 17592186055001 (:db/id (d/pull @conn [:db/id] [:t/stamp date]))))
           (d/transact conn [{:t/stamp date :t/day day}])
           (is (= day (:t/day (d/entity @conn 17592186055001)))))
         (finally (d/release conn) (d/delete-database cfg))))))

#?(:clj
   (defmacro ^:private with-attributes
     "A connection to a new database with attributes of the given types."
     [[conn config types] & body]
     `(let [cfg# (merge {:store {:backend :memory :id (random-uuid)} :schema-flexibility :write} ~config)]
        (d/create-database cfg#)
        (let [~conn (d/connect cfg#)]
          (try (d/transact ~conn (vec (for [[a# t#] ~types]
                                        (merge {:db/ident a# :db/cardinality :db.cardinality/one}
                                               (if (map? t#) t# {:db/valueType t#})))))
               ~@body
               (finally (d/release ~conn) (d/delete-database cfg#)))))))

#?(:clj
   (deftest a-lookup-finds-only-the-same-value
     (with-attributes [conn {} {:x/name :db.type/string
                                :x/key {:db/valueType :db.type/double :db/unique :db.unique/identity}
                                :x/a :db.type/double
                                :x/b :db.type/long
                                :x/a+b {:db/valueType :db.type/tuple :db/tupleAttrs [:x/a :x/b]
                                        :db/unique :db.unique/identity}}]
       ;; 2^53 + 1 is no double; compared as doubles the two are equal
       (d/transact conn [{:db/id 17592186055000 :x/key 9007199254740992.0 :x/a 9007199254740992.0 :x/b 1}])
       (doseq [[found lookup] [[17592186055000 [:x/key 9007199254740992]] [nil [:x/key 9007199254740993]]
                               [17592186055000 [:x/a+b [9007199254740992 1]]] [nil [:x/a+b [9007199254740993 1]]]
                               [nil [:x/key "x"]]]]
         (is (= found (:db/id (d/entity @conn lookup))) (pr-str lookup)))
       (is (thrown? Exception (d/transact conn [[:db/add [:x/key 9007199254740993] :x/name "wrong"]])))
       (is (thrown? Exception (d/transact conn [[:db/add "new" :x/key 9007199254740993]
                                                [:db/add "new" :x/name "wrong"]])))
       (is (nil? (:x/name (d/entity @conn 17592186055000)))))))

#?(:clj
   (deftest recorded-datoms-are-converted-too
     (with-attributes [conn {:keep-history? true} {:x/d :db.type/double
                                                   :x/f :db.type/float
                                                   :x/pair {:db/valueType :db.type/tuple
                                                            :db/tupleTypes [:db.type/double :db.type/bigint]}}]
       (let [t (inc (:max-tx @conn))]
         @(d/load-entities conn [[17592186055000 :x/d 7 t true] [17592186055000 :x/f 0.5 t true] [17592186055000 :x/pair [1 2] t true]])
         (let [stored (into {} (map (juxt #(d/ident @conn (:a %)) :v)) (d/datoms @conn :eavt))]
           (is (= [7.0 (float 0.5) [1.0 2N]] (map stored [:x/d :x/f :x/pair])))
           (is (= [Double Float] (map (comp class stored) [:x/d :x/f]))))
         (is (thrown-with-msg? Exception #"is not one of its declared type"
                               @(d/load-entities conn [[17592186055001 :x/f 0.1 (inc (:max-tx @conn)) true]]))))
       (testing "a retraction names the value as history has it"
         (let [e (:e (first (d/datoms @conn :aevt :x/d)))]
           (d/transact conn [(datom/datom e (d/entid @conn :x/d) 7 (inc (:max-tx @conn)) false)])
           (is (= #{[true Double] [false Double]}
                  (set (map (juxt :added (comp class :v)) (d/datoms (d/history @conn) :aevt :x/d))))))))))

#?(:clj
   (deftest an-open-database-converts-to-a-declared-type
     (with-attributes [conn {:schema-flexibility :read} {:x/d :db.type/double}]
       (d/transact conn [[:db/add 17592186055000 :x/d 7]])
       (d/transact conn [[:db/cas 17592186055000 :x/d 7 8]])
       (is (= 8.0 (:x/d (d/entity @conn 17592186055000)))))))

#?(:clj
   (deftest valid-time-takes-instants
     (with-attributes [conn {:keep-history? true} {:x/d :db.type/double}]
       (let [at #(java.time.Instant/ofEpochSecond %)
             tx (fn [from to] (d/transact conn {:tx-data [{:x/d 1.0}] :tx-meta {:db.valid/from from :db.valid/to to}}))]
         (is (= (java.util.Date. 1000) (:db.valid/from (:tx-meta (tx (at 1) (at 2))))))
         (is (thrown-with-msg? Exception #"Invalid valid-time window" (tx (at 2) (at 1))))))))

(deftest times-as-values
  (doseq [text ["2026-12-26T10:00:00.123456Z" "2026-12-26T10:00:00Z" "1969-12-31T23:59:59.000000001Z"
                "0001-01-01T00:00:00Z"
                #?(:clj "+12026-01-01T00:00:00Z" :cljs "+012026-01-01T00:00:00Z")]]
    (is (= text (str (time/parse-timestamp text)))))
  (doseq [text ["2026-12-26" "1969-12-31" "2024-02-29" "0001-01-01"]]
    (is (= text (str (time/parse-date text)))))
  (is (thrown? #?(:clj Exception :cljs js/Error) (time/parse-date "2026-02-30")))
  (is (thrown? #?(:clj Exception :cljs js/Error) (time/parse-timestamp "yesterday")))
  (is (thrown? #?(:clj Exception :cljs js/Error) (time/parse-timestamp "2026-02-30T00:00:00Z")))
  (doseq [[seconds nanos] [[0 1000000000] [0 -1] [0.5 0] #?(:cljs [8640000000000 1])]]
    (is (thrown? #?(:clj Exception :cljs js/Error) (time/of-epoch seconds nanos)) [seconds nanos]))
  (is (thrown? #?(:clj Exception :cljs js/Error) (time/of-epoch-day 0.5)))
  #?(:cljs (is (thrown? js/Error (time/of-epoch-day 100000001))))
  (let [a (time/parse-timestamp "2026-12-26T10:00:00.000000001Z")
        b (time/parse-timestamp "2026-12-26T10:00:00.000000001Z")
        c (time/parse-timestamp "2026-12-26T10:00:00.000000002Z")
        d #inst "2026-12-26T10:00:00Z"]
    (is (= a b))
    (is (= (hash a) (hash b)))
    (is (= [a c] (sort [c a])))
    (is (= #{a} (set [a b])))
    (testing "conversions keep the moment or refuse"
      (is (= (time/parse-timestamp "2026-12-26T10:00:00Z") (ds/conform-value :db.type/timestamp d)))
      (is (= d (ds/conform-value :db.type/instant (time/parse-timestamp "2026-12-26T10:00:00Z"))))
      (is (= #inst "1969-12-31T23:59:59.999Z"
             (ds/conform-value :db.type/instant (time/parse-timestamp "1969-12-31T23:59:59.999Z"))))
      (is (nil? (ds/conform-value :db.type/instant a)))
      (is (nil? (ds/conform-value :db.type/date d)))
      (is (nil? (ds/conform-value :db.type/timestamp "2026-12-26T10:00:00Z"))))
    (testing "an index orders both classes by time"
      (is (= [d a c] (sort value/compare-values [c d a])))
      (testing "next to values of any other type"
        (let [vs [d a c (time/parse-date "2026-12-26") "text" :keyword 7 'symbol (random-uuid) true]]
          (doseq [x vs y vs z vs
                  :when (and (neg? (value/compare-values x y)) (neg? (value/compare-values y z)))]
            (is (neg? (value/compare-values x z)) (pr-str x y z)))))
      (is (neg? (value/compare-values (time/parse-date "2026-12-25") (time/parse-date "2026-12-26")))))))

(deftest times-in-a-dump
  (doseq [v [(time/parse-timestamp "2026-12-26T10:00:00.123456789Z") (time/parse-date "1969-12-31")
             [(time/parse-date "2026-12-26") 1]
             #?(:clj 1.250M :cljs (fbd/bigdec (js/BigInt 1250) 3))]
          :let [record [1 :a v 536870913 true]]]
    (is (= record (mcbor/decode-record (mcbor/encode-record record))))))

#?(:clj
   (deftest a-resumed-import-tells-times-apart
     (let [digest @#'datahike.migrate/digest-of]
       (is (apply distinct? (map digest [(time/of-epoch 0 1) (time/of-epoch 0 2) (time/of-epoch 0 0)
                                         (java.util.Date. 0) (time/of-epoch-day 0)]))))))

#?(:clj
   (deftest times-in-json
     (doseq [v [(time/parse-timestamp "2026-12-26T10:00:00.123456789Z") (time/parse-date "1969-12-31")]]
       (is (= v (j/read-value (j/write-value-as-string v json/mapper) json/mapper))))))

#?(:cljs
   (deftest temporal-objects-can-be-transacted
     (when (exists? js/Temporal)
       (doseq [text ["2026-12-26T10:00:00.123456789Z" "1969-12-31T23:59:59.000000001Z"]]
         (is (= (time/parse-timestamp text)
                (ds/conform-value :db.type/timestamp (.from (.-Instant js/Temporal) text)))))
       (doseq [[text iso] [["2024-02-29" "2024-02-29"] ["0001-01-01" "0001-01-01"]
                           ["2024-02-29[u-ca=hebrew]" "2024-02-29"]]]
         (is (= (time/parse-date iso)
                (ds/conform-value :db.type/date (.from (.-PlainDate js/Temporal) text))))))))
