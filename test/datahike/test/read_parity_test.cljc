(ns datahike.test.read-parity-test
  (:require #?(:clj [clojure.test :refer [is]]
               :cljs [cljs.test :refer-macros [is]])
            [clojure.core.async :refer [<!]]
            [datahike.api :as d]
            [datahike.db :as db]
            [datahike.query :as q]
            [org.replikativ.persistent-sorted-set :as pss]
            [datahike.test.async #?(:clj :refer :cljs :refer-macros) [deftest-async]]
            #?(:cljs [datahike.test.cold-index :as cold])
            [datahike.test.read-parity :as parity :refer [check-reads graph reach-rules]]))

(defn- counted-attributes [db [query expected & args]]
  (let [attrs (atom #{})
        count-slice pss/count-slice]
    (binding [q/*query-result-cache?* false q/*disable-planner* false]
      (with-redefs [pss/count-slice (fn
                                      ([index from to cmp]
                                       (swap! attrs conj (:a from))
                                       (count-slice index from to cmp))
                                      #?(:cljs ([index from to cmp opts]
                                                (swap! attrs conj (:a from))
                                                (count-slice index from to cmp opts))))]
        (is (= expected (apply d/q query (db/new-snapshot db) args)))))
    @attrs))

(deftest-async unique-key-projection
  (let [db (graph)
        literal '[:find ?n :where [?e :code "A"] [?e :name ?n]]
        scalar '[:find ?n :in $ ?code :where [?e :name ?n] [?e :code ?code]]
        coll '[:find ?n :in $ [?code ...] :where [?e :name ?n] [?e :code ?code]]
        nonunique '[:find ?k :where [?e :part 17592186050004] [?e :code ?k]]
        many '[:find ?tag :where [?e :code "A"] [?e :tags ?tag]]
        point [[literal #{["Ada"]}] [scalar #{["Ada"]} "A"]
               [scalar #{["Beth"]} "B"] [scalar #{} "absent"]]
        ordinary [[coll #{["Ada"] ["Beth"]} ["A" "B"]] [many #{["a"] ["b"] ["c"]}]
                  [nonunique #{["A"]}]]]
    ;; Cover compilation and refreshing a cached plan on a new snapshot.
    (doseq [request point] (is (empty? (counted-attributes db request)) (str request)))
    (doseq [request ordinary] (is (seq (counted-attributes db request)) (str request)))
    (is (true? (<! (check-reads db (into point ordinary)))))))

(deftest-async ordered-stage-output-is-not-a-scalar-input
  (let [db (d/db-with (db/empty-db {:owner {:db/valueType :db.type/ref :db/unique :db.unique/identity}
                                    :link {:db/valueType :db.type/ref}})
                      [{:db/id 17592186050001 :owner 17592186050004 :name "A" :link 17592186050005}
                       {:db/id 17592186050002 :owner 17592186050005 :name "B" :link 17592186050004}])
        request ['[:find ?n :where [?a :link ?u] [(identity ?u) ?v]
                   [?e :owner ?v] [?e :name ?n]] #{["A"] ["B"]}]]
    ;; The last stage receives two ?v values. It still needs ordinary costing.
    (is (contains? (counted-attributes db request) (d/entid db :name)))
    (is (true? (<! (check-reads db [request]))))))

#?(:cljs
   (deftest-async bound-entity-seeks
     (let [snapshot (cold/snapshot-db! (graph))]
       ;; Check the physical index, including when using the relational resolver.
       ;; A single entity can have several matching datoms.
       (doseq [reference? [false true]
               [query inputs expected indexes]
               [['[:find ?e ?n :where [?e :code "A"] [?e :name ?n]] []
                 #{[17592186050001 "Ada"]} #{:avet :eavt}]
                ['[:find ?e ?t :where [?e :code "A"] [?e :tags ?t]] []
                 #{[17592186050001 "a"] [17592186050001 "b"] [17592186050001 "c"]} #{:avet :eavt}]
                ['[:find ?n :in $ ?e :where [?e :name ?n]] [17592186050002] #{["Beth"]} #{:eavt}]
                ['[:find ?e :in $ [?e ...] :where [?e :friend 17592186050002]] [[17592186050001]] #{[17592186050001]} #{:eavt}]
                ['[:find ?e :in $ [?e ...] :where [?e :friend 17592186050001]] [[17592186050001]] #{} #{:eavt}]
                ['[:find ?e ?n :in $ [?e ...] :where [?e :name ?n]] [[17592186050001 17592186050002]]
                 #{[17592186050001 "Ada"] [17592186050002 "Beth"]} #{:eavt}]
                ['[:find ?e ?n :in $ [?e ...] :where [?e :name ?n]] ;; too many scattered ids for a seek each
                 [(into [17592186050002 17592186050001 17592186050002]
                        (map #(+ 17592186050000 (* 100 %))) (range 1 9))]
                 #{[17592186050001 "Ada"] [17592186050002 "Beth"]} #{:aevt}]
                ['[:find ?e ?t :in $ [?e ...] :where [?e :tags ?t]] [[17592186050002 17592186050001 17592186050001]]
                 #{[17592186050001 "a"] [17592186050001 "b"] [17592186050001 "c"]} #{:eavt}]
                ['[:find ?n :in $ [?e ...] :where [?e :name ?n]] [[17592186050001 [:code "B"]]]
                 #{["Ada"] ["Beth"]} #{:aevt :avet}]]]
         (let [{:keys [db reads]} (cold/restore-db snapshot)
               result (<! (binding [q/*disable-planner* reference?]
                            (cold/run (d/q {:query query :args (into [db] inputs) :sync? false}))))]
           (is (= expected (:value result)) (pr-str [query reference? result]))
           (is (= indexes (set (map first @reads))) (pr-str [query reference? @reads])))))))

(deftest-async forward-closure
  (let [fixture #(d/db-with (graph)
                            (into [{:db/id 17592186050006 :friend [17592186050006]}
                                   {:db/id 17592186050007 :friend (vec (range 17592186050010 17592186050076))}
                                   {:db/id 17592186050075 :friend [17592186050076]}
                                   {:db/id 17592186050076 :friend [17592186050077]}]
                                  (for [i (range 17592186050100 17592186050171)] {:db/id i :friend [(inc i)]})))
        cases [['[:find ?e :in $ % :where (reach 17592186050001 ?e)] #{[17592186050001] [17592186050002] [17592186050003]} reach-rules]
               ['[:find ?e :in $ % :where (reach 17592186050003 ?e)] #{} reach-rules]
               ['[:find ?e :in $ % :where (reach 17592186050006 ?e)] #{[17592186050006]} reach-rules]
               ['[:find ?e :in $ % :where (reach 17592186050007 ?e)] (set (map vector (range 17592186050010 17592186050078))) reach-rules]
               ['[:find ?e :in $ % :where (reach 17592186050100 ?e)] (set (map vector (range 17592186050101 17592186050172))) reach-rules]
               ['[:find ?e :in $ % :where (reach 17592186050100 ?e)] #{[17592186050101] [17592186050102]}
                '[[(reach ?a ?b) [?a :friend ?b]]
                  [(reach ?a ?b) [?a :friend ?c] [(< ?c 17592186050102)] (reach ?c ?b)]]]]]
    (is (true? (<! (check-reads (fixture) cases))))
    #?(:cljs
       (let [snapshot (cold/snapshot-db! (fixture))]
         (doseq [[query expected rules] cases]
           (let [{:keys [db reads]} (cold/restore-db snapshot)
                 result (<! (cold/run (d/q {:query query :args [db rules] :sync? false})))]
             (is (= expected (:value result)) (pr-str [query result]))
             (is (= #{:eavt} (set (map first @reads))) (pr-str [query rules]))))))))

(deftest-async dependent-scans
  (is (true? (<! (check-reads (graph)
                              [['[:find ?e ?n :where [?e :name _] [(get-else $ ?e :part 999) ?p] [?p :name ?n]]
                                #{[17592186050001 "Dana"] [17592186050004 "Ellie"]}]
                               ['[:find ?e ?p ?n :where [?e :name _] [(get-else $ ?e :part [:code "B"]) ?p] [?p :name ?n]]
                                #{[17592186050001 17592186050004 "Dana"] [17592186050004 17592186050005 "Ellie"] [17592186050002 [:code "B"] "Beth"] [17592186050003 [:code "B"] "Beth"] [17592186050005 [:code "B"] "Beth"]}]
                               ['[:find ?e ?n :where [?e :name _] [(get-else $ ?e :part [:code "missing"]) ?p] [?p :name ?n]]
                                #{[17592186050001 "Dana"] [17592186050004 "Ellie"]}]])))))

(deftest-async scoped-plans
  (is (true? (<! (check-reads (graph)
                              [['[:find ?e :where (or [?e :code "A"] [?e :code "B"])] #{[17592186050001] [17592186050002]}]
                               ['[:find ?e :in $ [?e ...] :where (or [?e :code "A"] [?e :code "B"])]
                                #{[17592186050001] [[:code "A"]]} [17592186050001 [:code "A"]]]
                               ['[:find ?e :where [?e :name _] (not [?e :code _])] #{[17592186050004] [17592186050005]}]
                               ['[:find ?e :where [?e :name _] (not-join [?e] [?e :code ?x] [?other :name "absent"])]
                                #{[17592186050001] [17592186050002] [17592186050003] [17592186050004] [17592186050005]}]
                               ['[:find ?e :where [?e :name _] (or-join [?e] [?e :code ?x] [?e :part ?p])]
                                #{[17592186050001] [17592186050002] [17592186050003] [17592186050004]}]
                               ['[:find ?e :where (or (and [?e :name _] (not [?e :code _])) [?e :code "B"])] #{[17592186050002] [17592186050004] [17592186050005]}]
                               ['[:find ?e :where [?e :name _] (not (or [?e :code "B"] [?e :code "A"]))] #{[17592186050003] [17592186050004] [17592186050005]}]
                               ['[:find ?e :where [?e :name _] (not [?e :friend [:code "A"]])] #{[17592186050001] [17592186050003] [17592186050004] [17592186050005]}]
                               ['[:find ?e :where [?e :name _] (or [?e :friend [:code "B"]] [?e :code "C"])] #{[17592186050001] [17592186050003]}]
                               ['[:find ?e :where [?e :name _] (not-join [?e] [?e :friend ?f] [(missing? $ ?f :part)])]
                                #{[17592186050002] [17592186050003] [17592186050004] [17592186050005]}]
                               ['[:find ?e :where [?e :name _]
                                  (or-join [?e] (and [(get-else $ ?e :code "D") ?c] [(= ?c "D")]) [?e :code "B"])]
                                #{[17592186050002] [17592186050004] [17592186050005]}]])))))

(deftest-async portable-functions
  (is (true? (<! (check-reads (graph)
                              [['[:find ?x :where [?e :name "Beth"] [(inc ?e) ?x]] #{[17592186050003]}]
                               ['[:find ?prev ?e ?next :where [?e :name "Beth"]
                                  [(inc ?e) ?next] [(dec ?e) ?prev]] #{[17592186050001 17592186050002 17592186050003]}]
                               ['[:find ?e ?next ?later :where [?e :name "Beth"]
                                  [(inc ?e) ?next] [(inc ?next) ?later] [(- ?later 2) ?e]] #{[17592186050002 17592186050003 17592186050004]}]
                               ['[:find ?e :where [?e :name "Beth"]
                                  [(inc ?e) ?next] [(inc ?next) ?later] [(dec ?later) ?e]] #{}]
                               ['[:find ?x :where [?e :name ?name] [(clojure.string/upper-case ?name) ?x]
                                  [(clojure.string/starts-with? ?x "B")]] #{["BETH"]}]
                               ['[:find ?x :where [?e :code "B"] [(vector ?e 0) ?pair] [(first ?pair) ?x]] #{[17592186050002]}]
                               ['[:find ?x :where [?e :name "Ada"] [(hash-map :key ?e) ?obj] [(get ?obj :key) ?x]] #{[17592186050001]}]
                               ['[:find ?x :where [?e :code "B"] [(clojure.core/inc ?e) ?x]] #{[17592186050003]}]
                               ['[:find ?x :where [?e :name "Dana"] [(ground 4) ?n] [(clojure.math/sqrt ?n) ?x]] #{[2.0]}]])))))

(deftest-async portable-comparisons
  (is (true? (<! (check-reads (d/db-with (db/empty-db {:flag {:db/index true} :name {:db/index true}})
                                         [{:db/id 17592186050001 :flag false :name "A"} {:db/id 17592186050002 :flag true :name "B"}])
                              [['[:find ?x ?y :where [?x :name ?a] [?y :name ?b] [(< ?a ?b)]] #{[17592186050001 17592186050002]}]
                               ['[:find ?x ?y :where [?x :flag ?a] [?y :flag ?b] [(> ?a ?b)]] #{[17592186050002 17592186050001]}]
                               ['[:find ?e :where [?e :name ?n] [(> ?e "0")]] #{}]
                               ['[:find ?e :where [?e :name ?n] [(> ?e false)]] #{}]
                               ['[:find ?e :where [?e :name ?n] [(before? ?n ?e)]] #{}]
                               ['[:find ?x :where [?x :flag ?v] [(<= ?v false)] [(<= ?v true)]] #{[17592186050001]}]
                               ['[:find ?x :where [?x :name ?v] [(>= ?v "B")] [(>= ?v "A")]] #{[17592186050002]}]])))))

(deftest-async rule-scans
  (is (true? (<! (check-reads
                  (graph)
                  [['[:find ?b :in $ % :where (reach 17592186050001 ?b)] #{[17592186050001] [17592186050002] [17592186050003]} reach-rules]
                   ['[:find ?b :in $old % :where ($old reach 17592186050001 ?b)] #{[17592186050001] [17592186050002] [17592186050003]} reach-rules]
                   ['[:find ?a :in $ % :where (reach ?a 17592186050003)] #{[17592186050001] [17592186050002]} reach-rules]
                   ['[:find ?a ?b :in $ % :where (reach ?a ?b)]
                    #{[17592186050001 17592186050001] [17592186050001 17592186050002] [17592186050001 17592186050003] [17592186050002 17592186050001] [17592186050002 17592186050002] [17592186050002 17592186050003]} reach-rules]
                   ['[:find ?n :in $ % :where (reach 17592186050001 ?b) [?b :name ?n]]
                    #{["Ada"] ["Beth"] ["Charles"]} reach-rules]
                   ['[:find ?e :in $ % :where (named ?e)] #{[17592186050001] [17592186050002]}
                    '[[(named ?e) [?e :code "A"]] [(named ?e) [?e :code "B"]]]]
                   ['[:find ?e :in $ % :where (linked ?e)] #{[17592186050002] [17592186050003]}
                    '[[(linked ?e) [[:code "A"] :friend ?e]]]]
                   ['[:find ?a :in $ % ?b :where (reach ?a ?b)] #{[17592186050001] [17592186050002]} reach-rules [:code "B"]]
                   ['[:find ?a :in $ % [?b ...] :where (reach ?a ?b)] #{[17592186050001] [17592186050002]} reach-rules [[:code "B"] [:code "A"]]]
                   ;; The literal occupies column zero. ?b still reads column one.
                   ['[:find ?a ?b :in $ % :where (reach ?a ?b)] #{[17592186050001 17592186050004] [17592186050004 17592186050005] [17592186050001 17592186050005]}
                    '[[(reach ?a ?b) [?a :part ?b]]
                      [(reach ?a ?b) [?a :part ?c] (reach 17592186050004 ?b)]]]
                   ['[:find ?a ?b :in $ % :where (reach ?a ?b)] #{[17592186050001 17592186050002] [17592186050001 17592186050003] [17592186050002 17592186050001]}
                    '[[(reach ?a ?b) [?a :friend ?b]]
                      [(reach ?a ?b) [?a :friend ?c] [?c :friend ?b] (reach ?c 99)]]]])))))

(deftest-async compound-rule-bindings
  (let [walk '[[(walk ?head ?link ?budget) [(identity ?head) ?link]]
               [(walk ?head ?link ?budget) [(> ?budget 0)] [(dec ?budget) ?b2]
                [?prev :part ?link] (walk ?head ?prev ?b2)]]
        query '[:find ?link :in $ % ?head ?budget :where (walk ?head ?link ?budget)]]
    (is (true? (<! (check-reads
                    (graph)
                    [[query #{[17592186050001] [17592186050004]} walk 17592186050001 1]
                     [query #{[17592186050001] [17592186050004] [17592186050005]} walk 17592186050001 2]
                     ['[:find ?e :in $ % :where (reach ?e ?e)] #{[17592186050001] [17592186050002]} reach-rules]
                     ['[:find ?e :in $ % :where (reach ?e _)] #{[17592186050001] [17592186050002]} reach-rules]
                     ['[:find ?e :in $ % :where (reach [:code "A"] ?e)] #{[17592186050001] [17592186050002] [17592186050003]} reach-rules]
                     ['[:find ?target :in $ % ?start :where (reach ?start ?target)]
                      #{[17592186050001] [17592186050002] [17592186050003]} reach-rules [:code "A"]]
                     ['[:find ?a :in $ % ?x :where (reach ?a ?x)]
                      #{[17592186050001] [17592186050002]} (conj reach-rules '[(reach ?a ?b) [?a :name ?b]]) [:code "A"]]
                     ['[:find ?e :in $ % :where (named ?e :code)] #{[17592186050001]}
                      '[[(named ?e ?a) [?e ?a "A"]]]]
                     ['[:find ?n :in $ % :where (root ?x) [?x :name ?n]] #{["Ada"]}
                      '[[(root ?x) [(ground [:code "A"]) ?x]]]]
                     ['[:find ?a :in $ % ?enabled :where (active ?a ?enabled)]
                      #{[17592186050001] [17592186050002] [17592186050003]}
                      '[[(active ?a ?enable) [?a :code "A"]]
                        [(active ?a ?enable) [(= ?enable true)] [?b :friend ?a] (active ?b ?enable)]] true]
                     ['[:find ?e :in $ % :where (reach 17592186050001 ?e)] #{[17592186050002]}
                      '[[(reach ?a ?b) [?a :friend ?b] [(get-else $ ?b :code "D") ?c] [(= ?c "B")]]
                        [(reach ?a ?b) [?a :friend ?c] (reach ?c ?b)]]]
                     ['[:find ?e :in $ % :where (reach 17592186050001 ?e)] #{[17592186050001] [17592186050002] [17592186050003] [17592186050004]}
                      '[[(reach ?a ?b) (or [?a :friend ?b] [?a :part ?b])]
                        [(reach ?a ?b) [?a :friend ?c] (reach ?c ?b)]]]]))))))

(deftest-async complex-inputs
  (is (true? (<! (check-reads
                  (graph)
                  [['[:find ?n ?x :in $ $b :where [?e :name ?n] [$b ?e ?x]]
                    #{["Ada" "hi"] ["Dana" "you"]} [[17592186050001 "hi"] [17592186050004 "you"]]]
                   ['[:find ?e ?n ?x :in $ [[?e ?x]] :where [?e :name ?n]]
                    #{[17592186050001 "Ada" 17592186050002] [17592186050001 "Ada" 17592186050003] [17592186050002 "Beth" 17592186050004]} [[17592186050001 17592186050002] [17592186050001 17592186050003] [17592186050002 17592186050004]]]
                   ['[:find ?e ?a :in $ ?a :where [?e ?a "B"]] #{[17592186050002 :code]} :code]
                   ['[:find ?e ?a :in $ [?a ...] :where [?e ?a "Ada"]]
                    #{[17592186050001 [:db/ident :name]]} [[:db/ident :name] :code]]
                   ['[:find ?e ?n :in $ ?attr :where [?e ?attr ?n] [?e :code _]]
                    #{[17592186050001 "Ada"] [17592186050002 "Beth"] [17592186050003 "Charles"]} [:db/ident :name]]
                   ['[:find ?e :where (or (and [(ground "A") ?c] [?e :code ?c])
                                          (and [(ground "B") ?c] [?e :code ?c]))] #{[17592186050001] [17592186050002]}]
                   ['[:find ?n :where (or [(ground [:code "A"]) ?x] [(ground [:code "B"]) ?x]) [?x :name ?n]]
                    #{["Ada"] ["Beth"]}]
                   ['[:find ?e ?n :in $ ?attr :where [?e :name ?v] [(get-else $ ?e ?attr "X") ?n]]
                    #{[17592186050001 "A"] [17592186050002 "B"] [17592186050003 "C"] [17592186050004 "X"] [17592186050005 "X"]} :code]
                   ['[:find ?e :where [?e :name _] [(missing? $ ?e :_friend)]] #{[17592186050004] [17592186050005]}]
                   ['[:find ?e ?n :where [?e :name ?v] [(q [:find ?f . :in $ ?e :where [?e :code ?f]] $ ?e) ?n]]
                    #{[17592186050001 "A"] [17592186050002 "B"] [17592186050003 "C"]}]
                   ['[:find ?x :where [(datahike.api/q [:find ?e :where [?e :code _]] $) [[?x]]]]
                    #{[17592186050001] [17592186050002] [17592186050003]}]
                   ['[:find ?x :where [?e :code "A"] [(datahike.api/pull $ [:name] ?e) ?x]]
                    #{[{:name "Ada"}]}]
                   ['[:find ?x :where [(datahike.api/pull-many $ {:selector [:name] :eids [17592186050002 17592186050001 17592186050002]}) ?x]]
                    #{[[{:name "Beth"} {:name "Ada"} {:name "Beth"}]]}]
                   ['[:find ?n :where [(datahike.query/q [:find ?x :where [?e :name ?x]] $) [[?n]]]]
                    #{["Ada"] ["Beth"] ["Charles"] ["Dana"] ["Ellie"]}]])))))

(deftest-async nested-mode-inheritance
  (is (true? (<! (check-reads
                  (graph)
                  [['[:find ?x :where [(datahike.api/pull $ {:selector [:name] :eid 17592186050001 :sync? false}) ?x]]
                    #{[{:name "Ada"}]}]
                   ['[:find ?x :where [(datahike.api/pull-many $ {:selector [:name] :eids [17592186050002 17592186050001] :sync? false}) ?x]]
                    #{[[{:name "Beth"} {:name "Ada"}]]}]
                   ['[:find ?x :where [(q {:query [:find ?n . :where [17592186050001 :name ?n]] :sync? false} $) ?x]]
                    #{["Ada"]}]
                   ['[:find ?x :where [(datahike.api/q {:query [:find ?n . :where [17592186050002 :name ?n]] :sync? true} $) ?x]]
                    #{["Beth"]}]])))))

(deftest-async named-logical-scopes
  ;; A source-qualified clause can use either container. Do not convert
  ;; argument vectors or accept an unqualified vector-spelled call.
  (let [cases [['[:find ?e :in $old :where ($old or [?e :name "Ada"] [?e :name "Dana"])] #{[17592186050001] [17592186050004]}]
               ['[:find ?e :in $old :where ($old or-join [?e] [?e :name "Ada"] [?e :name "Dana"])] #{[17592186050001] [17592186050004]}]
               ['[:find ?e :in $old :where [$old ?e :name _] ($old not [?e :friend 17592186050002])] #{[17592186050002] [17592186050003] [17592186050004] [17592186050005]}]
               ['[:find ?e :in $old :where [$old ?e :name _] ($old not-join [?e] [?e :friend 17592186050002])]
                #{[17592186050002] [17592186050003] [17592186050004] [17592186050005]}]
               ['[:find ?e :in $old :where ($old or [?e :friend ?e] [?e :name "Dana"])] #{[17592186050004]}]
               ['[:find ?e :in $old :where [$old ?e :name _] ($old not [?e :friend ?e])] #{[17592186050001] [17592186050002] [17592186050003] [17592186050004] [17592186050005]}]
               ['[:find ?e :in $old :where ($old ?e :name "Ada")] #{[17592186050001]}]
               ['[:find ?e :where [$ ?e :code ?c] ($ (some? ?c))] #{[17592186050001] [17592186050002] [17592186050003]}]
               ['[:find ?v :where [$ 17592186050002 :name ?n] ($ (identity ?n) ?v)] #{["Beth"]}]
               ['[:find ?v :where [$ ?e :name "Dana"] ($ (get-else $ ?e :code false) ?v)] #{[false]}]]]
    (is (true? (<! (check-reads (graph)
                                (for [[query result] cases
                                      spelling [vec identity]]
                                  [(update query (dec (count query)) spelling) result])))))))

(deftest-async reverse-unindexed-attribute
  (let [db (d/db-with (db/empty-db) [{:db/id 17592186050001 :name "A" :n 99}
                                     {:db/id 17592186050002 :name "B" :n 17592186050001}])]
    (is (true? (<! (check-reads db
                                [['[:find ?e :where [?e :name _] [(missing? $ ?e :_n)]] #{[17592186050002]}]]))))))

(deftest-async stored-tuples-are-data
  (let [db (d/db-with (db/empty-db {:uid {:db/unique :db.unique/identity}
                                    :payload {:db/valueType :db.type/tuple
                                              :db/tupleTypes [:db.type/keyword :db.type/string]}
                                    :friend {:db/valueType :db.type/ref}})
                      [{:db/id 17592186050100 :uid "u0" :payload [:uid "u1"] :friend 17592186050200}
                       {:db/id 17592186050200 :uid "u1"}])]
    (is (true? (<! (check-reads db
                                [['[:find ?x :where [17592186050100 :payload ?x] [17592186050100 :friend ?x]] #{}]
                                 ['[:find ?x :where [17592186050100 :friend ?x] [17592186050100 :payload ?x]] #{}]
                                 ;; The relational batch matcher has historically
                                 ;; interpreted stored pairs in entity position.
                                 [(with-meta '[:find ?x :where [17592186050100 :payload ?x] [?x :uid _]]
                                    {::parity/reference #{[[:uid "u1"]]}}) #{}]
                                 ['[:find ?x :in $ % :where [17592186050100 :payload ?x] (reach 17592186050100 ?x)] #{} reach-rules]]))))))

(deftest-async attribute-from-an-earlier-scan
  (let [db (d/db-with (db/empty-db nil {:schema-flexibility :read} {:datahike/branching-factor 8})
                      (into [{:db/id 17592186050001 :db/ident :name} {:db/id 17592186050200 :name "Alice" :aid 17592186050001}
                             {:db/id 17592186050300 :name "Bob" :aid 17592186050001}]
                            (map #(hash-map :db/id % :name "Test") (range 17592186050004 17592186050094))))]
    (is (true? (<! (check-reads db
                                [['[:find ?n :where [17592186050200 [:db/ident :name] ?n]] #{["Alice"]}]
                                 ['[:find ?n :where [17592186050200 17592186050001 ?n]] #{["Alice"]}]
                                 ['[:find ?a :where [17592186050200 :aid ?a] (or [17592186050200 ?a "Alice"] [17592186050300 ?a "Bob"])] #{[17592186050001]}]]))))))

(deftest-async pull-reads
  (is (true? (<! (check-reads
                  (graph)
                  [[{:selector [:name {:friend [:name]}] :eid [:code "A"]}
                    {:name "Ada" :friend [{:name "Beth"} {:name "Charles"}]}]
                   [{:selector [:name {:_friend [:name]}] :eid 17592186050002}
                    {:name "Beth" :_friend [{:name "Ada"}]}]
                   [{:selector '[[:name :as :title] (default :age 42) (limit :tags 2)] :eid 17592186050001}
                    {:title "Ada" :age 42 :tags ["a" "b"]}]
                   [{:selector [:name] :eid 999} nil]
                   [{:selector [:name] :eids '(17592186050002 17592186050001 17592186050002 999)}
                    [{:name "Beth"} {:name "Ada"} {:name "Beth"}]]
                   [{:query '[:find ?e (pull ?e [:name]) (count ?f) :where [?e :friend ?f]]
                     :order-by '[?e :asc]}
                    [[17592186050001 {:name "Ada"} 2] [17592186050002 {:name "Beth"} 1]]]
                   [{:query '[:find ?e (pull ?e [:tags]) :where [?e :name _]] :order-by '[?e :asc]}
                    [[17592186050001 {:tags ["a" "b" "c"]}] [17592186050002 nil] [17592186050003 nil] [17592186050004 nil] [17592186050005 nil]]]])))))

(deftest-async database-functions
  (let [db (d/db-with (graph) [{:db/id 17592186050001 :enabled false :no-match 42}])]
    (is (true? (<! (check-reads db
                                [['[:find ?e ?v :where [?e :name _] [(get-else $ ?e :code false) ?v]]
                                  #{[17592186050001 "A"] [17592186050002 "B"] [17592186050003 "C"] [17592186050004 false] [17592186050005 false]}]
                                 ['[:find ?e ?a ?v :where [?e :name _] [(get-some $ ?e :enabled :code) [?a ?v]]]
                                  #{[17592186050001 :enabled false] [17592186050002 :code "B"] [17592186050003 :code "C"]}]
                                 ['[:find ?e :where [?e :name _] [(missing? $ ?e :enabled)]]
                                  #{[17592186050002] [17592186050003] [17592186050004] [17592186050005]}]
                                 ['[:find ?e :where [?e :name _] [(get-else $ ?e :code "D") ?v] [(= ?v "D")]]
                                  #{[17592186050004] [17592186050005]}]
                                 ['[:find ?e ?v :where [?e :name ?v] [(get-else $ ?e :code "Dana") ?v]]
                                  #{[17592186050004 "Dana"]}]
                                 ['[:find ?e ?v :where [?e :name ?n] [(get-else $ ?e :code ?n) ?v]]
                                  #{[17592186050001 "A"] [17592186050002 "B"] [17592186050003 "C"] [17592186050004 "Dana"] [17592186050005 "Ellie"]}]
                                 ['[:find ?v :where [(get-else $ [:code "Z"] :name false) ?v]] #{[false]}]
                                 ['[:find ?v :where [(get-else $ [:code "A"] :no-match 0) ?v]] #{[42]}]
                                 ['[:find ?v :where [(get-else $ 17592186050001 :enabled true) ?v]] #{[false]}]
                                 ['[:find ?e ?v :where [?e :part ?p] [?p :name _] [(get-else $ ?p :code false) ?v]]
                                  #{[17592186050001 false] [17592186050004 false]}]
                                 ['[:find ?e :where [?e :name ?v] [(missing? $ ?v :code)]]
                                  #{[17592186050001] [17592186050002] [17592186050003] [17592186050004] [17592186050005]}]
                                 ['[:find ?v :in $ ?e :where [(get-else $ ?e :name false) ?v]]
                                  #{["Beth"]} [:code "B"]]]))))))

(def names '[:find ?e ?name :where [?e :name ?name]])

(deftest-async filtered-reads
  (let [view #(d/filter % (fn [_ d] (not= 17592186050001 (:e d))))
        cases [[names #{[17592186050002 "Beth"] [17592186050003 "Charles"] [17592186050004 "Dana"] [17592186050005 "Ellie"]}]
               [{:query '[:find ?e :where [?e :code _]] :limit 2} #{[17592186050002] [17592186050003]}]
               ['[:find ?e :where [?e :name ?n] [(>= ?n "Ada")] [(<= ?n "Beth")]] #{[17592186050002]}]
               ['[:find ?e :where [?e :code "A"]] #{}]
               ['[:find ?e :where [?e :name _] [(missing? $ ?e :code)]] #{[17592186050004] [17592186050005]}]
               [{:selector [:name] :eids [17592186050001 17592186050002 17592186050001]} [{:name "Beth"}]]]]
    (is (true? (<! (check-reads (graph) view cases))))))

(deftest-async history-events
  (let [[db t1 t2] (parity/timeline)
        ;; A point estimate must never truncate historical versions.
        cases [['[:find ?n :where [?e :code "A"] [?e :name ?n]] #{["Ada"] ["Alice"]}]
               ['[:find ?v ?tx ?op :where [17592186050001 :name ?v ?tx ?op]]
                #{["Ada" t1 true] ["Ada" t2 false] ["Alice" t2 true]}]
               ['[:find ?v ?tx ?at :where [17592186050001 :name ?v ?tx false] [?tx :db/txInstant ?at]]
                #{["Ada" t2 parity/second-instant]}]
               ['[:find ?e :where [?e :name "Ada" _ false]] #{[17592186050001]}]
               ['[:find ?tx :where [17592186050001 :name _ ?tx false] [(> ?tx 0)]] #{[t2]}]
               [{:query '[:find ?e :where [?e :name _]] :limit 2} #{[17592186050001] [17592186050002]}]
               ['[:find ?tag ?op :where [17592186050001 :tags ?tag _ ?op]]
                #{["a" true] ["a" false] ["b" true] ["c" true]}]]]
    (is (true? (<! (check-reads db d/history cases))))))

(deftest-async time-selected-reads
  (doseq [date? [false true]]
    (let [[db t1] (parity/timeline)
          view #(d/as-of % (if date? parity/first-instant t1))
          cases [[names #{[17592186050001 "Ada"] [17592186050002 "Beth"]}]
                 ['[:find ?v :where [17592186050001 :name ?v _ true]] #{["Ada"]}]
                 ['[:find ?v :where [17592186050001 :name ?v _ false]] #{}]
                 ['[:find ?e :where [?e :name "Alice"]] #{}]
                 ['[:find ?name :where [[:code "A"] :name ?name]] #{["Ada"]}]
                 ['[:find (pull ?e [:name]) . :where [?e :code "A"]] {:name "Ada"}]
                 [{:selector [:name] :eid [:code "A"]} {:name "Ada"}]
                 [{:selector [:name] :eids [17592186050002 17592186050001 17592186050002]} [{:name "Beth"} {:name "Ada"} {:name "Beth"}]]
                 ['[:find ?v :where [17592186050001 :tags ?v]] #{["a"] ["b"]}]]]
      (is (true? (<! (check-reads db view cases)))))
    (let [[db t1] (parity/timeline)
          view #(d/since % (if date? parity/first-instant t1))]
      (is (true? (<! (check-reads db view [[names #{[17592186050001 "Alice"]}]
                                           ['[:find ?v :where [17592186050001 :tags ?v]] #{["c"]}]
                                           [{:selector [:name] :eid 17592186050001} {:name "Alice"}]])))))))

(deftest-async nested-views
  (let [[db t1] (parity/timeline)
        view #(d/history (d/as-of % t1))]
    (is (true? (<! (check-reads db view [[names #{[17592186050001 "Ada"] [17592186050002 "Beth"]}]
                                         ['[:find ?x :where [17592186050001 :tags ?x _ false]] #{}]])))))
  (let [[db _ t2] (parity/timeline)
        view #(d/filter (d/as-of % t2) (fn [_ d] (and (:added d) (not= :db/txInstant (:a d)))))]
    (is (true? (<! (check-reads db view [[names #{[17592186050001 "Alice"] [17592186050002 "Beth"]}]
                                         ['[:find ?v :where [17592186050001 :tags ?v]] #{["b"] ["c"]}]]))))))

(deftest-async out-of-order-tx-instants
  ;; The last tx is visible at the cutoff, but the previous one is not.
  (let [build #(-> (db/empty-db {} {:keep-history? true})
                   (parity/tx-at parity/first-instant [{:db/id 17592186050001 :name "Ada" :code "A"}])
                   (parity/tx-at #inst "2024-01-03T00:00:00Z" [[:db/add 17592186050001 :name "Alice"]])
                   (parity/imported-at parity/second-instant [{:db/id 17592186050002 :name "Beth"}]))]
    (is (true? (<! (check-reads (build) #(d/as-of % parity/second-instant)
                                [[names #{[17592186050001 "Ada"] [17592186050002 "Beth"]}]
                                 ['[:find ?n :where [?e :code "A"] [?e :name ?n]] #{["Ada"]}]
                                 [{:selector [:name] :eid 17592186050001} {:name "Ada"}]]))))
    (is (true? (<! (check-reads (build) #(d/since % parity/second-instant)
                                [[names #{[17592186050001 "Alice"]}]]))))))

(deftest-async same-tx-ties
  (let [[db] (parity/timeline)
        db (d/db-with db [[:db/retract 17592186050001 :tags "b"] [:db/add 17592186050001 :tags "b"]
                          [:db/add 17592186050001 :tags "d"] [:db/retract 17592186050001 :tags "d"]])
        at (:max-tx db)]
    (is (true? (<! (check-reads db #(d/as-of % at)
                                [['[:find ?v :where [17592186050001 :tags ?v]] #{["b"] ["c"]}]]))))))

(deftest-async named-views
  (let [[db t1] (parity/timeline)
        visible #(d/filter % (fn [_ d] (= 17592186050001 (:e d))))
        cases [['[:find ?then ?now :in $then $now
                  :where [$then ?e :name ?then] [$now ?e :name ?now]]
                #{["Ada" "Alice"]}]]]
    (is (true? (<! (check-reads db [#(d/as-of % t1) visible] cases))))))

(deftest-async named-rule-scans
  (let [[db t1] (parity/timeline)
        rules '[[(named ?n) [(:code "A") :name ?n]]
                [(indirect ?n) (named ?n)]]]
    (is (true? (<! (check-reads db [identity #(d/as-of % t1)]
                                [['[:find ?n ?p :in $ $old % :where (named ?n) ($old named ?p)]
                                  #{["Alice" "Ada"]} rules]
                                 ['[:find ?n ?p :in $ $old % :where (both ?n ?p)]
                                  #{["Alice" "Ada"]}
                                  '[[(both ?n ?p) [17592186050001 :name ?n] [$old 17592186050001 :name ?p]]]]
                                 ['[:find ?p :in $ $old % :where ($old indirect ?p)]
                                  #{["Ada"]} rules]
                                 ['[:find ?p :in $now $old % :where (or ($old named ?p) ($now named ?p))]
                                  #{["Ada"] ["Alice"]} rules]])))))
  (let [db (d/db-with (graph) [[:db/add 17592186050003 :friend 17592186050004]])]
    (is (true? (<! (check-reads db [identity #(d/filter % (fn [_ d] (not= 17592186050003 (:e d))))]
                                [['[:find ?x :in $ $visible % :where ($visible reach 17592186050001 ?x)]
                                  #{[17592186050001] [17592186050002] [17592186050003]} reach-rules]])))))
  (let [before (graph)
        db (d/db-with before [[:db/add 17592186050003 :friend 17592186050004]])]
    (is (true? (<! (check-reads db [identity #(d/as-of % (:max-tx before))]
                                [['[:find ?x :in $ $old % :where ($old reach 17592186050001 ?x)]
                                  #{[17592186050001] [17592186050002] [17592186050003]} reach-rules]
                                 ['[:find ?x :in $ $old % :where (reach 17592186050001 ?x) (not ($old reach 17592186050001 ?x))]
                                  #{[17592186050004]} reach-rules]
                                 ['[:find ?x :in $ $old % ?e :where ($old reach ?e ?x)]
                                  #{[17592186050001] [17592186050002] [17592186050003]} reach-rules [:code "A"]]]))))))

(deftest-async attribute-references
  (doseq [cutoff [:current :date :id]]
    (let [before (-> (db/empty-db nil {:keep-history? true
                                       :schema-flexibility :write})
                     (parity/tx-at #inst "2023-12-31T00:00:00Z"
                                   [{:db/ident :name :db/valueType :db.type/string
                                     :db/cardinality :db.cardinality/one}])
                     (parity/tx-at parity/first-instant [{:db/id 17592186060000 :name "Alice"}]))
          db (parity/tx-at before parity/second-instant [[:db/add 17592186060000 :name "Beth"]])
          ident-ref [(d/entid db :db/ident) :name]
          past? (not= :current cutoff)
          view (case cutoff
                 :current identity
                 :id #(d/as-of % (:max-tx before))
                 :date #(d/as-of % parity/first-instant))
          n (if past? "Alice" "Beth")]
      (is (true? (<! (check-reads db view
                                  [['[:find ?e :where [?e :name "Alice"]] (if past? #{[17592186060000]} #{})]
                                   ['[:find ?v :where [17592186060000 :name ?v]] #{[n]}]
                                   [[:find '?v :where [17592186060000 ident-ref '?v]] #{[n]}]
                                   ['[:find ?v :in $ ?a :where [17592186060000 ?a ?v]] #{[n]} ident-ref]
                                   ['[:find ?a ?v :where [17592186060000 ?a ?v]] #{[(d/entid db :name) n]}]
                                   ['[:find (pull ?e [:name]) :where [?e :name _]] [[{:name n}]]]])))))))

(deftest-async since-can-select-an-older-value
  (let [db (-> (db/empty-db {:code {:db/unique :db.unique/identity}}
                            {:keep-history? true})
               (parity/tx-at #inst "2024-01-03T00:00:00Z" [{:db/id 17592186050001 :code "A" :name "Alice"}])
               (parity/imported-at parity/first-instant [[:db/add 17592186050001 :name "Beth"]]))
        cases [['[:find ?n :where [?e :code "A"] [?e :name ?n]] #{["Alice"]}]
               ['[:find ?n :where [?e :code "A"] [(get-else $ ?e :name "none") ?n]] #{["Alice"]}]]]
    (is (true? (<! (check-reads db #(d/since % parity/second-instant) cases))))))

(deftest-async sibling-snapshot-cutoffs
  ;; Same branch, same tx ids, different transaction timestamps.
  (let [base (parity/tx-at (db/empty-db {} {:keep-history? true})
                           parity/first-instant [{:db/id 17592186050001 :name "Ada"}])
        as-at #(d/as-of (parity/tx-at base % [[:db/add 17592186050001 :name "Alice"]])
                        parity/second-instant)
        early (as-at parity/second-instant)
        late (as-at #inst "2024-01-03T00:00:00Z")]
    (is (= #{[17592186050001 "Alice"]} (d/q names early)))
    (is (= #{[17592186050001 "Ada"]} (d/q names late)))))

(deftest-async valid-time-windows
  (let [from parity/first-instant
        at parity/second-instant
        until #inst "2024-01-03"
        all #{[17592186050001 "Alice"] [17592186050002 "Beth"] [17592186050003 "Cara"]}]
    (doseq [[view expected]
            [[#(d/valid-at % from) #{[17592186050003 "Cara"]}]
             [#(d/valid-at % at) all]
             [#(d/valid-at % until) #{[17592186050003 "Cara"]}]
             [#(d/valid-between % from at) #{[17592186050003 "Cara"]}]
             [#(d/valid-between % at until) all]
             [#(d/valid-between % until #inst "2024-01-04") #{[17592186050003 "Cara"]}]
             [#(d/valid-during % at until) #{[17592186050001 "Alice"] [17592186050002 "Beth"]}]
             [#(d/valid-during % from at) #{}]
             [#(d/valid-at (d/valid-during % at until) until) #{}]
             [#(d/valid-all (d/valid-at % until)) #{[17592186050003 "Cara"]}]]]
      (is (true? (<! (check-reads (first (parity/validity)) view [[names expected]])))))))

(deftest-async valid-time-supersession
  (let [query '[:find ?n ?tx ?op :where [17592186050001 :name ?n ?tx ?op]]]
    (doseq [at [parity/first-instant parity/second-instant #inst "2024-01-03"]]
      (let [[db before after] (parity/validity)
            events (if (= at parity/second-instant)
                     #{["Ada" after false] ["Alice" after true]}
                     #{["Ada" before true]})]
        (is (true? (<! (check-reads db #(d/valid-at (d/history %) at)
                                    [[query events]]))))))
    (let [[db before] (parity/validity)]
      (is (true? (<! (check-reads db #(d/valid-at (d/as-of % before) parity/second-instant)
                                  [[query #{["Ada" before true]}]
                                   [{:selector [:name] :eid [:code "A"]} {:name "Ada"}]])))))))

(deftest-async valid-time-visible-demand
  (let [view #(-> %
                  (d/filter (fn [_ d] (not= 17592186050001 (:e d))))
                  (d/valid-at parity/second-instant)
                  (d/filter (fn [_ d] (not= 17592186050003 (:e d)))))
        cases [[{:query names :limit 1} #{[17592186050002 "Beth"]}]
               [{:selector [:name] :eids [17592186050001 17592186050002 17592186050003 17592186050002]} [{:name "Beth"} {:name "Beth"}]]
               ['[:find (pull ?e [:name]) . :where [?e :name "Beth"]] {:name "Beth"}]]]
    (is (true? (<! (check-reads (first (parity/validity)) view cases))))))

(deftest-async valid-time-wrap-order
  (let [[db before] (parity/validity)
        point (d/valid-at (d/history db) parity/second-instant)]
    (doseq [view [point (d/filter point (constantly true))
                  (d/valid-all point) (d/valid-at point nil)
                  (d/history (d/filter point (constantly true)))]]
      (is (= :temporal/wrap-order
             (try (d/as-of view before) nil
                  (catch #?(:clj Exception :cljs :default) ex (:error (ex-data ex)))))))))
