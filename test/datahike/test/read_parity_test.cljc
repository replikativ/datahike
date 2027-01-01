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
        nonunique '[:find ?k :where [?e :part 4] [?e :code ?k]]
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
                      [{:db/id 1 :owner 4 :name "A" :link 5}
                       {:db/id 2 :owner 5 :name "B" :link 4}])
        request ['[:find ?n :where [?a :link ?u] [(identity ?u) ?v]
                   [?e :owner ?v] [?e :name ?n]] #{["A"] ["B"]}]]
    ;; The last stage receives two ?v values. It still needs ordinary costing.
    (is (contains? (counted-attributes db request) :name))
    (is (true? (<! (check-reads db [request]))))))

#?(:cljs
   (deftest-async bound-entity-seeks
     (let [snapshot (cold/snapshot-db! (graph))]
       ;; Check the physical index, including when using the relational resolver.
       ;; A single entity can have several matching datoms.
       (doseq [reference? [false true]
               [query inputs expected indexes]
               [['[:find ?e ?n :where [?e :code "A"] [?e :name ?n]] []
                 #{[1 "Ada"]} #{:avet :eavt}]
                ['[:find ?e ?t :where [?e :code "A"] [?e :tags ?t]] []
                 #{[1 "a"] [1 "b"] [1 "c"]} #{:avet :eavt}]
                ['[:find ?n :in $ ?e :where [?e :name ?n]] [2] #{["Beth"]} #{:eavt}]
                ['[:find ?e :in $ [?e ...] :where [?e :friend 2]] [[1]] #{[1]} #{:eavt}]
                ['[:find ?e :in $ [?e ...] :where [?e :friend 1]] [[1]] #{} #{:eavt}]
                ['[:find ?e ?n :in $ [?e ...] :where [?e :name ?n]] [[1 2]]
                 #{[1 "Ada"] [2 "Beth"]} #{:eavt}]
                ['[:find ?e ?n :in $ [?e ...] :where [?e :name ?n]] [[2 1 2 99]]
                 #{[1 "Ada"] [2 "Beth"]} #{:aevt}]
                ['[:find ?e ?t :in $ [?e ...] :where [?e :tags ?t]] [[2 1 1]]
                 #{[1 "a"] [1 "b"] [1 "c"]} #{:eavt}]
                ['[:find ?n :in $ [?e ...] :where [?e :name ?n]] [[1 [:code "B"]]]
                 #{["Ada"] ["Beth"]} #{:aevt :avet}]]]
         (let [{:keys [db reads]} (cold/restore-db snapshot)
               result (<! (binding [q/*disable-planner* reference?]
                            (cold/run (d/q {:query query :args (into [db] inputs) :sync? false}))))]
           (is (= expected (:value result)) (pr-str [query reference? result]))
           (is (= indexes (set (map first @reads))) (pr-str [query reference? @reads])))))))

(deftest-async forward-closure
  (let [fixture #(d/db-with (graph)
                            (into [{:db/id 6 :friend [6]}
                                   {:db/id 7 :friend (vec (range 10 76))}
                                   {:db/id 75 :friend [76]}
                                   {:db/id 76 :friend [77]}]
                                  (for [i (range 100 171)] {:db/id i :friend [(inc i)]})))
        cases [['[:find ?e :in $ % :where (reach 1 ?e)] #{[1] [2] [3]} reach-rules]
               ['[:find ?e :in $ % :where (reach 3 ?e)] #{} reach-rules]
               ['[:find ?e :in $ % :where (reach 6 ?e)] #{[6]} reach-rules]
               ['[:find ?e :in $ % :where (reach 7 ?e)] (set (map vector (range 10 78))) reach-rules]
               ['[:find ?e :in $ % :where (reach 100 ?e)] (set (map vector (range 101 172))) reach-rules]
               ['[:find ?e :in $ % :where (reach 100 ?e)] #{[101] [102]}
                '[[(reach ?a ?b) [?a :friend ?b]]
                  [(reach ?a ?b) [?a :friend ?c] [(< ?c 102)] (reach ?c ?b)]]]]]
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
                                #{[1 "Dana"] [4 "Ellie"]}]
                               ['[:find ?e ?p ?n :where [?e :name _] [(get-else $ ?e :part [:code "B"]) ?p] [?p :name ?n]]
                                #{[1 4 "Dana"] [4 5 "Ellie"] [2 [:code "B"] "Beth"] [3 [:code "B"] "Beth"] [5 [:code "B"] "Beth"]}]
                               ['[:find ?e ?n :where [?e :name _] [(get-else $ ?e :part [:code "missing"]) ?p] [?p :name ?n]]
                                #{[1 "Dana"] [4 "Ellie"]}]])))))

(deftest-async scoped-plans
  (is (true? (<! (check-reads (graph)
                              [['[:find ?e :where (or [?e :code "A"] [?e :code "B"])] #{[1] [2]}]
                               ['[:find ?e :in $ [?e ...] :where (or [?e :code "A"] [?e :code "B"])]
                                #{[1] [[:code "A"]]} [1 [:code "A"]]]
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
                                #{[2] [4] [5]}]])))))

(deftest-async portable-functions
  (is (true? (<! (check-reads (graph)
                              [['[:find ?x :where [?e :name "Beth"] [(inc ?e) ?x]] #{[3]}]
                               ['[:find ?prev ?e ?next :where [?e :name "Beth"]
                                  [(inc ?e) ?next] [(dec ?e) ?prev]] #{[1 2 3]}]
                               ['[:find ?e ?next ?later :where [?e :name "Beth"]
                                  [(inc ?e) ?next] [(inc ?next) ?later] [(- ?later 2) ?e]] #{[2 3 4]}]
                               ['[:find ?e :where [?e :name "Beth"]
                                  [(inc ?e) ?next] [(inc ?next) ?later] [(dec ?later) ?e]] #{}]
                               ['[:find ?x :where [?e :name ?name] [(clojure.string/upper-case ?name) ?x]
                                  [(clojure.string/starts-with? ?x "B")]] #{["BETH"]}]
                               ['[:find ?x :where [?e :code "B"] [(vector ?e 0) ?pair] [(first ?pair) ?x]] #{[2]}]
                               ['[:find ?x :where [?e :name "Ada"] [(hash-map :key ?e) ?obj] [(get ?obj :key) ?x]] #{[1]}]
                               ['[:find ?x :where [?e :code "B"] [(clojure.core/inc ?e) ?x]] #{[3]}]
                               ['[:find ?x :where [?e :name "Dana"] [(clojure.math/sqrt ?e) ?x]] #{[2.0]}]])))))

(deftest-async portable-comparisons
  (is (true? (<! (check-reads (d/db-with (db/empty-db {:flag {:db/index true} :name {:db/index true}})
                                         [{:db/id 1 :flag false :name "A"} {:db/id 2 :flag true :name "B"}])
                              [['[:find ?x ?y :where [?x :name ?a] [?y :name ?b] [(< ?a ?b)]] #{[1 2]}]
                               ['[:find ?x ?y :where [?x :flag ?a] [?y :flag ?b] [(> ?a ?b)]] #{[2 1]}]
                               ['[:find ?e :where [?e :name ?n] [(> ?e "0")]] #{}]
                               ['[:find ?e :where [?e :name ?n] [(> ?e false)]] #{}]
                               ['[:find ?e :where [?e :name ?n] [(before? ?n ?e)]] #{}]
                               ['[:find ?x :where [?x :flag ?v] [(<= ?v false)] [(<= ?v true)]] #{[1]}]
                               ['[:find ?x :where [?x :name ?v] [(>= ?v "B")] [(>= ?v "A")]] #{[2]}]])))))

(deftest-async rule-scans
  (is (true? (<! (check-reads
                  (graph)
                  [['[:find ?b :in $ % :where (reach 1 ?b)] #{[1] [2] [3]} reach-rules]
                   ['[:find ?b :in $old % :where ($old reach 1 ?b)] #{[1] [2] [3]} reach-rules]
                   ['[:find ?a :in $ % :where (reach ?a 3)] #{[1] [2]} reach-rules]
                   ['[:find ?a ?b :in $ % :where (reach ?a ?b)]
                    #{[1 1] [1 2] [1 3] [2 1] [2 2] [2 3]} reach-rules]
                   ['[:find ?n :in $ % :where (reach 1 ?b) [?b :name ?n]]
                    #{["Ada"] ["Beth"] ["Charles"]} reach-rules]
                   ['[:find ?e :in $ % :where (named ?e)] #{[1] [2]}
                    '[[(named ?e) [?e :code "A"]] [(named ?e) [?e :code "B"]]]]
                   ['[:find ?e :in $ % :where (linked ?e)] #{[2] [3]}
                    '[[(linked ?e) [[:code "A"] :friend ?e]]]]
                   ['[:find ?a :in $ % ?b :where (reach ?a ?b)] #{[1] [2]} reach-rules [:code "B"]]
                   ['[:find ?a :in $ % [?b ...] :where (reach ?a ?b)] #{[1] [2]} reach-rules [[:code "B"] [:code "A"]]]
                   ;; The literal occupies column zero. ?b still reads column one.
                   ['[:find ?a ?b :in $ % :where (reach ?a ?b)] #{[1 4] [4 5] [1 5]}
                    '[[(reach ?a ?b) [?a :part ?b]]
                      [(reach ?a ?b) [?a :part ?c] (reach 4 ?b)]]]
                   ['[:find ?a ?b :in $ % :where (reach ?a ?b)] #{[1 2] [1 3] [2 1]}
                    '[[(reach ?a ?b) [?a :friend ?b]]
                      [(reach ?a ?b) [?a :friend ?c] [?c :friend ?b] (reach ?c 99)]]]])))))

(deftest-async compound-rule-bindings
  (let [walk '[[(walk ?head ?link ?budget) [(identity ?head) ?link]]
               [(walk ?head ?link ?budget) [(> ?budget 0)] [(dec ?budget) ?b2]
                [?prev :part ?link] (walk ?head ?prev ?b2)]]
        query '[:find ?link :in $ % ?head ?budget :where (walk ?head ?link ?budget)]]
    (is (true? (<! (check-reads
                    (graph)
                    [[query #{[1] [4]} walk 1 1]
                     [query #{[1] [4] [5]} walk 1 2]
                     ['[:find ?e :in $ % :where (reach ?e ?e)] #{[1] [2]} reach-rules]
                     ['[:find ?e :in $ % :where (reach ?e _)] #{[1] [2]} reach-rules]
                     ['[:find ?e :in $ % :where (reach [:code "A"] ?e)] #{[1] [2] [3]} reach-rules]
                     ['[:find ?target :in $ % ?start :where (reach ?start ?target)]
                      #{[1] [2] [3]} reach-rules [:code "A"]]
                     ['[:find ?a :in $ % ?x :where (reach ?a ?x)]
                      #{[1] [2]} (conj reach-rules '[(reach ?a ?b) [?a :name ?b]]) [:code "A"]]
                     ['[:find ?e :in $ % :where (named ?e :code)] #{[1]}
                      '[[(named ?e ?a) [?e ?a "A"]]]]
                     ['[:find ?n :in $ % :where (root ?x) [?x :name ?n]] #{["Ada"]}
                      '[[(root ?x) [(ground [:code "A"]) ?x]]]]
                     ['[:find ?a :in $ % ?enabled :where (active ?a ?enabled)]
                      #{[1] [2] [3]}
                      '[[(active ?a ?enable) [?a :code "A"]]
                        [(active ?a ?enable) [(= ?enable true)] [?b :friend ?a] (active ?b ?enable)]] true]
                     ['[:find ?e :in $ % :where (reach 1 ?e)] #{[2]}
                      '[[(reach ?a ?b) [?a :friend ?b] [(get-else $ ?b :code "D") ?c] [(= ?c "B")]]
                        [(reach ?a ?b) [?a :friend ?c] (reach ?c ?b)]]]
                     ['[:find ?e :in $ % :where (reach 1 ?e)] #{[1] [2] [3] [4]}
                      '[[(reach ?a ?b) (or [?a :friend ?b] [?a :part ?b])]
                        [(reach ?a ?b) [?a :friend ?c] (reach ?c ?b)]]]]))))))

(deftest-async complex-inputs
  (is (true? (<! (check-reads
                  (graph)
                  [['[:find ?n ?x :in $ $b :where [?e :name ?n] [$b ?e ?x]]
                    #{["Ada" "hi"] ["Dana" "you"]} [[1 "hi"] [4 "you"]]]
                   ['[:find ?e ?n ?x :in $ [[?e ?x]] :where [?e :name ?n]]
                    #{[1 "Ada" 2] [1 "Ada" 3] [2 "Beth" 4]} [[1 2] [1 3] [2 4]]]
                   ['[:find ?e ?a :in $ ?a :where [?e ?a "B"]] #{[2 :code]} :code]
                   ['[:find ?e ?a :in $ [?a ...] :where [?e ?a "Ada"]]
                    #{} [[:db/ident :name] :code]]
                   ['[:find ?e ?n :in $ ?attr :where [?e ?attr ?n]] #{} [:db/ident :name]]
                   ['[:find ?e :where (or (and [(ground "A") ?c] [?e :code ?c])
                                          (and [(ground "B") ?c] [?e :code ?c]))] #{[1] [2]}]
                   ['[:find ?n :where (or [(ground [:code "A"]) ?x] [(ground [:code "B"]) ?x]) [?x :name ?n]]
                    #{["Ada"] ["Beth"]}]
                   ['[:find ?e ?n :in $ ?attr :where [?e :name ?v] [(get-else $ ?e ?attr "X") ?n]]
                    #{[1 "A"] [2 "B"] [3 "C"] [4 "X"] [5 "X"]} :code]
                   ['[:find ?e :where [?e :name _] [(missing? $ ?e :_friend)]] #{[4] [5]}]
                   ['[:find ?e ?n :where [?e :name ?v] [(q [:find ?f . :in $ ?e :where [?e :code ?f]] $ ?e) ?n]]
                    #{[1 "A"] [2 "B"] [3 "C"]}]
                   ['[:find ?x :where [(datahike.api/q [:find ?e :where [?e :code _]] $) [[?x]]]]
                    #{[1] [2] [3]}]
                   ['[:find ?x :where [?e :code "A"] [(datahike.api/pull $ [:name] ?e) ?x]]
                    #{[{:name "Ada"}]}]
                   ['[:find ?x :where [(datahike.api/pull-many $ {:selector [:name] :eids [2 1 2]}) ?x]]
                    #{[[{:name "Beth"} {:name "Ada"} {:name "Beth"}]]}]
                   ['[:find ?n :where [(datahike.query/q [:find ?x :where [?e :name ?x]] $) [[?n]]]]
                    #{["Ada"] ["Beth"] ["Charles"] ["Dana"] ["Ellie"]}]])))))

(deftest-async nested-mode-inheritance
  (is (true? (<! (check-reads
                  (graph)
                  [['[:find ?x :where [(datahike.api/pull $ {:selector [:name] :eid 1 :sync? false}) ?x]]
                    #{[{:name "Ada"}]}]
                   ['[:find ?x :where [(datahike.api/pull-many $ {:selector [:name] :eids [2 1] :sync? false}) ?x]]
                    #{[[{:name "Beth"} {:name "Ada"}]]}]
                   ['[:find ?x :where [(q {:query [:find ?n . :where [1 :name ?n]] :sync? false} $) ?x]]
                    #{["Ada"]}]
                   ['[:find ?x :where [(datahike.api/q {:query [:find ?n . :where [2 :name ?n]] :sync? true} $) ?x]]
                    #{["Beth"]}]])))))

(deftest-async named-logical-scopes
  ;; A source-qualified clause can use either container. Do not convert
  ;; argument vectors or accept an unqualified vector-spelled call.
  (let [cases [['[:find ?e :in $old :where ($old or [?e :name "Ada"] [?e :name "Dana"])] #{[1] [4]}]
               ['[:find ?e :in $old :where ($old or-join [?e] [?e :name "Ada"] [?e :name "Dana"])] #{[1] [4]}]
               ['[:find ?e :in $old :where [$old ?e :name _] ($old not [?e :friend 2])] #{[2] [3] [4] [5]}]
               ['[:find ?e :in $old :where [$old ?e :name _] ($old not-join [?e] [?e :friend 2])]
                #{[2] [3] [4] [5]}]
               ['[:find ?e :in $old :where ($old or [?e :friend ?e] [?e :name "Dana"])] #{[4]}]
               ['[:find ?e :in $old :where [$old ?e :name _] ($old not [?e :friend ?e])] #{[1] [2] [3] [4] [5]}]
               ['[:find ?e :in $old :where ($old ?e :name "Ada")] #{[1]}]
               ['[:find ?e :where [$ ?e :code ?c] ($ (some? ?c))] #{[1] [2] [3]}]
               ['[:find ?v :where [$ 2 :name ?n] ($ (identity ?n) ?v)] #{["Beth"]}]
               ['[:find ?v :where [$ ?e :name "Dana"] ($ (get-else $ ?e :code false) ?v)] #{[false]}]]]
    (is (true? (<! (check-reads (graph)
                                (for [[query result] cases
                                      spelling [vec identity]]
                                  [(update query (dec (count query)) spelling) result])))))))

(deftest-async reverse-unindexed-attribute
  (let [db (d/db-with (db/empty-db) [{:db/id 1 :name "A" :n 99}
                                     {:db/id 2 :name "B" :n 1}])]
    (is (true? (<! (check-reads db
                                [['[:find ?e :where [?e :name _] [(missing? $ ?e :_n)]] #{[2]}]]))))))

(deftest-async stored-tuples-are-data
  (let [db (d/db-with (db/empty-db {:uid {:db/unique :db.unique/identity}
                                    :payload {:db/valueType :db.type/tuple
                                              :db/tupleTypes [:db.type/keyword :db.type/string]}
                                    :friend {:db/valueType :db.type/ref}})
                      [{:db/id 100 :uid "u0" :payload [:uid "u1"] :friend 200}
                       {:db/id 200 :uid "u1"}])]
    (is (true? (<! (check-reads db
                                [['[:find ?x :where [100 :payload ?x] [100 :friend ?x]] #{}]
                                 ['[:find ?x :where [100 :friend ?x] [100 :payload ?x]] #{}]
                                 ;; The relational batch matcher has historically
                                 ;; interpreted stored pairs in entity position.
                                 [(with-meta '[:find ?x :where [100 :payload ?x] [?x :uid _]]
                                    {::parity/reference #{[[:uid "u1"]]}}) #{}]
                                 ['[:find ?x :in $ % :where [100 :payload ?x] (reach 100 ?x)] #{} reach-rules]]))))))

(deftest-async attribute-from-an-earlier-scan
  (let [db (d/db-with (db/empty-db nil {:schema-flexibility :read} {:datahike/branching-factor 8})
                      (into [{:db/id 1 :db/ident :name} {:db/id 200 :name "Alice" :aid 1}
                             {:db/id 300 :name "Bob" :aid 1}]
                            (map #(hash-map :db/id % :name "Test") (range 4 94))))]
    (is (true? (<! (check-reads db
                                [['[:find ?n :where [200 [:db/ident :name] ?n]] #{["Alice"]}]
                                 ['[:find ?n :where [200 1 ?n]] #{["Alice"]}]
                                 ['[:find ?a :where [200 :aid ?a] (or [200 ?a "Alice"] [300 ?a "Bob"])] #{[1]}]]))))))

(deftest-async wide-pulls
  (let [selector '[[:name :as :title] :db/id (limit :tags 2) (default :age 42)
                   {:friend [:name]} {:_friend [:name]} :enabled :a :b :c :d :e :f :g :z]
        db (d/db-with (graph) [{:db/id 1 :enabled false :private "omit"}
                               {:db/id 6 :tags (mapv str (range 100)) :z "last"}])
        ada {:db/id 1 :title "Ada" :age 42 :tags ["a" "b"] :enabled false
             :friend [{:name "Beth"} {:name "Charles"}] :_friend [{:name "Beth"}]}]
    ;; The middle entity exceeds the probe. Its late attribute must still
    ;; appear, and no entity can supply a value to the next one.
    (is (true? (<! (check-reads db
                                [[{:selector selector :eids [1 6 3 1]}
                                  [ada {:db/id 6 :age 42 :tags ["0" "1"] :z "last"}
                                   {:db/id 3 :title "Charles" :age 42 :_friend [{:name "Ada"}]} ada]]
                                 [{:selector (vec (cons :db/id (map #(keyword (str "missing" %)) (range 15)))) :eid 999}
                                  nil]]))))))

(deftest-async pull-reads
  (is (true? (<! (check-reads
                  (graph)
                  [[{:selector [:name {:friend [:name]}] :eid [:code "A"]}
                    {:name "Ada" :friend [{:name "Beth"} {:name "Charles"}]}]
                   [{:selector [:name {:_friend [:name]}] :eid 2}
                    {:name "Beth" :_friend [{:name "Ada"}]}]
                   [{:selector '[[:name :as :title] (default :age 42) (limit :tags 2)] :eid 1}
                    {:title "Ada" :age 42 :tags ["a" "b"]}]
                   [{:selector [:name] :eid 999} nil]
                   [{:selector [:name] :eids '(2 1 2 999)}
                    [{:name "Beth"} {:name "Ada"} {:name "Beth"}]]
                   [{:query '[:find ?e (pull ?e [:name]) (count ?f) :where [?e :friend ?f]]
                     :order-by '[?e :asc]}
                    [[1 {:name "Ada"} 2] [2 {:name "Beth"} 1]]]
                   [{:query '[:find ?e (pull ?e [:tags]) :where [?e :name _]] :order-by '[?e :asc]}
                    [[1 {:tags ["a" "b" "c"]}] [2 nil] [3 nil] [4 nil] [5 nil]]]])))))

(deftest-async database-functions
  (let [db (d/db-with (graph) [{:db/id 1 :enabled false :no-match 42}])]
    (is (true? (<! (check-reads db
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
                                  #{[1] [2] [3] [4] [5]}]
                                 ['[:find ?v :in $ ?e :where [(get-else $ ?e :name false) ?v]]
                                  #{["Beth"]} [:code "B"]]]))))))

(def names '[:find ?e ?name :where [?e :name ?name]])

(deftest-async filtered-reads
  (let [view #(d/filter % (fn [_ d] (not= 1 (:e d))))
        cases [[names #{[2 "Beth"] [3 "Charles"] [4 "Dana"] [5 "Ellie"]}]
               [{:query '[:find ?e :where [?e :code _]] :limit 2} #{[2] [3]}]
               ['[:find ?e :where [?e :name ?n] [(>= ?n "Ada")] [(<= ?n "Beth")]] #{[2]}]
               ['[:find ?e :where [?e :code "A"]] #{}]
               ['[:find ?e :where [?e :name _] [(missing? $ ?e :code)]] #{[4] [5]}]
               [{:selector [:name] :eids [1 2 1]} [{:name "Beth"}]]]]
    (is (true? (<! (check-reads (graph) view cases))))))

(deftest-async history-events
  (let [[db t1 t2] (parity/timeline)
        ;; A point estimate must never truncate historical versions.
        cases [['[:find ?n :where [?e :code "A"] [?e :name ?n]] #{["Ada"] ["Alice"]}]
               ['[:find ?v ?tx ?op :where [1 :name ?v ?tx ?op]]
                #{["Ada" t1 true] ["Ada" t2 false] ["Alice" t2 true]}]
               ['[:find ?v ?tx ?at :where [1 :name ?v ?tx false] [?tx :db/txInstant ?at]]
                #{["Ada" t2 parity/second-instant]}]
               ['[:find ?e :where [?e :name "Ada" _ false]] #{[1]}]
               ['[:find ?tx :where [1 :name _ ?tx false] [(> ?tx 0)]] #{[t2]}]
               [{:query '[:find ?e :where [?e :name _]] :limit 2} #{[1] [2]}]
               ['[:find ?tag ?op :where [1 :tags ?tag _ ?op]]
                #{["a" true] ["a" false] ["b" true] ["c" true]}]]]
    (is (true? (<! (check-reads db d/history cases))))))

(deftest-async time-selected-reads
  (doseq [date? [false true]]
    (let [[db t1] (parity/timeline)
          view #(d/as-of % (if date? parity/first-instant t1))
          cases [[names #{[1 "Ada"] [2 "Beth"]}]
                 ['[:find ?v :where [1 :name ?v _ true]] #{["Ada"]}]
                 ['[:find ?v :where [1 :name ?v _ false]] #{}]
                 ['[:find ?e :where [?e :name "Alice"]] #{}]
                 ['[:find ?name :where [[:code "A"] :name ?name]] #{["Ada"]}]
                 ['[:find (pull ?e [:name]) . :where [?e :code "A"]] {:name "Ada"}]
                 [{:selector [:name] :eid [:code "A"]} {:name "Ada"}]
                 [{:selector [:name] :eids [2 1 2]} [{:name "Beth"} {:name "Ada"} {:name "Beth"}]]
                 ['[:find ?v :where [1 :tags ?v]] #{["a"] ["b"]}]]]
      (is (true? (<! (check-reads db view cases)))))
    (let [[db t1] (parity/timeline)
          view #(d/since % (if date? parity/first-instant t1))]
      (is (true? (<! (check-reads db view [[names #{[1 "Alice"]}]
                                           ['[:find ?v :where [1 :tags ?v]] #{["c"]}]
                                           [{:selector [:name] :eid 1} {:name "Alice"}]])))))))

(deftest-async nested-views
  (let [[db t1] (parity/timeline)
        view #(d/history (d/as-of % t1))]
    (is (true? (<! (check-reads db view [[names #{[1 "Ada"] [2 "Beth"]}]
                                         ['[:find ?x :where [1 :tags ?x _ false]] #{}]])))))
  (let [[db _ t2] (parity/timeline)
        view #(d/filter (d/as-of % t2) (fn [_ d] (and (:added d) (not= :db/txInstant (:a d)))))]
    (is (true? (<! (check-reads db view [[names #{[1 "Alice"] [2 "Beth"]}]
                                         ['[:find ?v :where [1 :tags ?v]] #{["b"] ["c"]}]]))))))

(deftest-async out-of-order-tx-instants
  ;; The last tx is visible at the cutoff, but the previous one is not.
  (let [build #(-> (db/empty-db {} {:keep-history? true})
                   (parity/tx-at parity/first-instant [{:db/id 1 :name "Ada" :code "A"}])
                   (parity/tx-at #inst "2024-01-03T00:00:00Z" [[:db/add 1 :name "Alice"]])
                   (parity/tx-at parity/second-instant [{:db/id 2 :name "Beth"}]))]
    (is (true? (<! (check-reads (build) #(d/as-of % parity/second-instant)
                                [[names #{[1 "Ada"] [2 "Beth"]}]
                                 ['[:find ?n :where [?e :code "A"] [?e :name ?n]] #{["Ada"]}]
                                 [{:selector [:name] :eid 1} {:name "Ada"}]]))))
    (is (true? (<! (check-reads (build) #(d/since % parity/second-instant)
                                [[names #{[1 "Alice"]}]]))))))

(deftest-async same-tx-ties
  (let [[db] (parity/timeline)
        db (d/db-with db [[:db/retract 1 :tags "b"] [:db/add 1 :tags "b"]
                          [:db/add 1 :tags "d"] [:db/retract 1 :tags "d"]])
        at (:max-tx db)]
    (is (true? (<! (check-reads db #(d/as-of % at)
                                [['[:find ?v :where [1 :tags ?v]] #{["b"] ["c"]}]]))))))

(deftest-async named-views
  (let [[db t1] (parity/timeline)
        visible #(d/filter % (fn [_ d] (= 1 (:e d))))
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
                                  '[[(both ?n ?p) [1 :name ?n] [$old 1 :name ?p]]]]
                                 ['[:find ?p :in $ $old % :where ($old indirect ?p)]
                                  #{["Ada"]} rules]
                                 ['[:find ?p :in $now $old % :where (or ($old named ?p) ($now named ?p))]
                                  #{["Ada"] ["Alice"]} rules]])))))
  (let [db (d/db-with (graph) [[:db/add 3 :friend 4]])]
    (is (true? (<! (check-reads db [identity #(d/filter % (fn [_ d] (not= 3 (:e d))))]
                                [['[:find ?x :in $ $visible % :where ($visible reach 1 ?x)]
                                  #{[1] [2] [3]} reach-rules]])))))
  (let [before (graph)
        db (d/db-with before [[:db/add 3 :friend 4]])]
    (is (true? (<! (check-reads db [identity #(d/as-of % (:max-tx before))]
                                [['[:find ?x :in $ $old % :where ($old reach 1 ?x)]
                                  #{[1] [2] [3]} reach-rules]
                                 ['[:find ?x :in $ $old % :where (reach 1 ?x) (not ($old reach 1 ?x))]
                                  #{[4]} reach-rules]
                                 ['[:find ?x :in $ $old % ?e :where ($old reach ?e ?x)]
                                  #{[1] [2] [3]} reach-rules [:code "A"]]]))))))

(deftest-async attribute-references
  (doseq [cutoff [:current :date :id]]
    (let [before (-> (db/empty-db nil {:attribute-refs? true :keep-history? true
                                       :schema-flexibility :write})
                     (parity/tx-at #inst "2023-12-31T00:00:00Z"
                                   [{:db/ident :name :db/valueType :db.type/string
                                     :db/cardinality :db.cardinality/one}])
                     (parity/tx-at parity/first-instant [{:db/id 10000 :name "Alice"}]))
          db (parity/tx-at before parity/second-instant [[:db/add 10000 :name "Beth"]])
          ident-ref [(get-in db [:ident-ref-map :db/ident]) :name]
          past? (not= :current cutoff)
          view (case cutoff
                 :current identity
                 :id #(d/as-of % (:max-tx before))
                 :date #(d/as-of % parity/first-instant))
          n (if past? "Alice" "Beth")]
      (is (true? (<! (check-reads db view
                                  [['[:find ?e :where [?e :name "Alice"]] (if past? #{[10000]} #{})]
                                   ['[:find ?v :where [10000 :name ?v]] #{[n]}]
                                   [[:find '?v :where [10000 ident-ref '?v]] #{[n]}]
                                   ['[:find ?v :in $ ?a :where [10000 ?a ?v]] #{[n]} ident-ref]
                                   ['[:find ?a ?v :where [10000 ?a ?v]] #{[(get-in db [:ident-ref-map :name]) n]}]
                                   ['[:find (pull ?e [:name]) :where [?e :name _]] [[{:name n}]]]])))))))

(deftest-async since-can-select-an-older-value
  (let [db (-> (db/empty-db {:code {:db/unique :db.unique/identity}}
                            {:keep-history? true})
               (parity/tx-at #inst "2024-01-03T00:00:00Z" [{:db/id 1 :code "A" :name "Alice"}])
               (parity/tx-at parity/first-instant [[:db/add 1 :name "Beth"]]))
        cases [['[:find ?n :where [?e :code "A"] [?e :name ?n]] #{["Alice"]}]
               ['[:find ?n :where [?e :code "A"] [(get-else $ ?e :name "none") ?n]] #{["Alice"]}]]]
    (is (true? (<! (check-reads db #(d/since % parity/second-instant) cases))))))

(deftest-async sibling-snapshot-cutoffs
  ;; Same branch, same tx ids, different transaction timestamps.
  (let [base (parity/tx-at (db/empty-db {} {:keep-history? true})
                           parity/first-instant [{:db/id 1 :name "Ada"}])
        as-at #(d/as-of (parity/tx-at base % [[:db/add 1 :name "Alice"]])
                        parity/second-instant)
        early (as-at parity/second-instant)
        late (as-at #inst "2024-01-03T00:00:00Z")]
    (is (= #{[1 "Alice"]} (d/q names early)))
    (is (= #{[1 "Ada"]} (d/q names late)))))

(deftest-async valid-time-windows
  (let [from parity/first-instant
        at parity/second-instant
        until #inst "2024-01-03"
        all #{[1 "Alice"] [2 "Beth"] [3 "Cara"]}]
    (doseq [[view expected]
            [[#(d/valid-at % from) #{[3 "Cara"]}]
             [#(d/valid-at % at) all]
             [#(d/valid-at % until) #{[3 "Cara"]}]
             [#(d/valid-between % from at) #{[3 "Cara"]}]
             [#(d/valid-between % at until) all]
             [#(d/valid-between % until #inst "2024-01-04") #{[3 "Cara"]}]
             [#(d/valid-during % at until) #{[1 "Alice"] [2 "Beth"]}]
             [#(d/valid-during % from at) #{}]
             [#(d/valid-at (d/valid-during % at until) until) #{}]
             [#(d/valid-all (d/valid-at % until)) #{[3 "Cara"]}]]]
      (is (true? (<! (check-reads (first (parity/validity)) view [[names expected]])))))))

(deftest-async valid-time-supersession
  (let [query '[:find ?n ?tx ?op :where [1 :name ?n ?tx ?op]]]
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
                  (d/filter (fn [_ d] (not= 1 (:e d))))
                  (d/valid-at parity/second-instant)
                  (d/filter (fn [_ d] (not= 3 (:e d)))))
        cases [[{:query names :limit 1} #{[2 "Beth"]}]
               [{:selector [:name] :eids [1 2 3 2]} [{:name "Beth"} {:name "Beth"}]]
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
