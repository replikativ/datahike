(ns ^:no-doc datahike.query.rule-table
  (:require [is.simm.partial-cps.async :as pa #?@(:cljs [:refer-macros [async async+sync]] :clj [:refer [async+sync]])]
            [datahike.array :refer [a=]]
            [datahike.datom :as datom]
            [datahike.db.utils :as dbu]
            [datahike.query.analyze :as analyze]
            [datahike.query.cancel :as cancel]
            [datahike.query.rule-graph :as graph]
            [datahike.query.relation :as rel]
            [datahike.query.resource :as resource]))

(defn- called-rules
  "The rules that `form` calls at any depth."
  [rules form]
  (into #{} (comp (filter sequential?) (map first) (filter #(contains? rules %)))
        (tree-seq sequential? seq form)))

(defn- reaches?
  "Can evaluating `form` call a rule of `group`?"
  [rules group form]
  (loop [todo (called-rules rules form), seen #{}]
    (if-let [r (first todo)]
      (or (contains? group r)
          (let [seen (conj seen r)]
            (recur (into (disj todo r) (remove seen) (called-rules rules (rules r))) seen)))
      false)))

(defn- form-vars [form]
  (into #{} (filter analyze/free-var?) (tree-seq sequential? seq form)))

(defn- branch-body [branch]
  (if (analyze/branch-group? branch) branch [branch]))

(defn- output-vars
  "The variables that `clause` can bind."
  [rules clause]
  (if (contains? rules (first clause))
    (form-vars (rest clause))
    (let [{:keys [type binding join-vars sub-clauses]} (analyze/classify-clause clause)]
      (case type
        (:predicate :not :not-join) #{}
        :function (form-vars binding)
        :or-join (form-vars join-vars)
        :and (into #{} (mapcat #(output-vars rules %)) sub-clauses)
        (form-vars clause)))))

(defn- stable-function?
  "A function that hands on a value it was given. The tables tell values apart
   by identity, so one that computes new values could fill them forever."
  [{:keys [fn-sym args]}]
  (and (contains? '#{identity ground} fn-sym) (not-any? seq? args)))

(defn- tabled-branch?
  "Can the tables evaluate `branch`? Besides calls of its own `group` it may hold
   what yields only stored values and filters. None of these may reach back
   into `group`, whose answers are still incomplete when they run."
  [rules group supported? [head & body]]
  (let [params (analyze/rule-params head)
        bound (into (set (analyze/required-rule-params head)) (mapcat #(output-vars rules %)) body)]
    (letfn [(call? [clause] (contains? rules (first clause)))
            (outside? [clause] (not (reaches? rules group clause)))
            (yields-stored? [clause]
              (if (call? clause)
                (supported? (first clause))
                (let [{:keys [type sub-clauses branches] :as ci} (analyze/classify-clause clause)]
                  (case type
                    :pattern (analyze/data-pattern? clause)
                    (:predicate :not :not-join) true
                    :function (stable-function? ci)
                    :and (every? yields-stored? sub-clauses)
                    (:or :or-join) (every? #(every? yields-stored? (branch-body %)) branches)
                    false))))]
      (and (every? analyze/free-var? params)
           (= (count params) (count (set params)))
           (every? bound params)
           (every? #(if (call? %)
                      (or (contains? group (first %)) (supported? (first %)))
                      (and (outside? %) (yields-stored? %)))
                   body)))))

(defn tabled-rule-predicate
  "Analyze only rules reachable from an invoked rule. A recursive group and
   its dependencies must all use branches that the tables can evaluate. Cache
   each visited group's decision for the lifetime of these query inputs."
  [rules]
  (let [decisions (volatile! {})]
    (letfn [(decide [root]
              (when-not (contains? @decisions root)
                (doseq [group (graph/components rules [root])
                        :when (not (contains? @decisions (first group)))]
                  ;; A group met again below itself is not one the tables can take.
                  (vswap! decisions into (map #(vector % {:supported? false :tabled? false})) group)
                  (let [supported? (every? (fn [r] (every? #(tabled-branch? rules group (comp :supported? decide) %) (rules r)))
                                           group)
                        decision {:supported? supported? :tabled? (and supported? (graph/recursive-group? rules group))}]
                    (vswap! decisions into (map #(vector % decision)) group))))
              (get @decisions root))]
      (comp boolean :tabled? decide))))

(defn- binding-key-fn
  "Intern values by object identity. On JS, Map also handles primitives by
   value, except that its signed zeros need separate keys."
  [account]
  (let [tokens #?(:clj (java.util.IdentityHashMap.) :cljs (js/Map.))
        #?@(:cljs [negative-zero (js-obj)])]
    (fn [x]
      (or #?(:cljs (when (js/Object.is x (/ -1 js/Infinity)) negative-zero) :clj nil)
          (.get tokens x)
          (let [token #?(:clj (Object.) :cljs (js-obj))]
            (resource/reserve! account 2)
            #?(:clj (.put tokens x token) :cljs (.set tokens x token))
            token)))))

(defn- datom-row-fn [account]
  ;; A storage cursor may decode the same datom into fresh objects on every
  ;; scan. Keep one representative per physical fact, including tx and added.
  (let [rows (volatile! (sorted-map-by datom/cmp-temporal-datoms-eavt-quick))]
    (fn [[e a v tx added?]]
      (let [key (datom/datom e a v tx added?)]
        (or (get @rows key)
            (let [row #?(:clj [e a v tx added?] :cljs #js [e a v tx added?])]
              (resource/reserve! account (resource/rows-slots 2 5))
              (vswap! rows assoc key row)
              row))))))

(defn- collection-rows [source account tick]
  ;; Realize each row's cells once, including rows from reducibles or
  ;; primitive arrays that produce fresh boxed values on each traversal.
  (map (fn [row]
         (tick)
         (resource/reserve! account 1)
         (into [] (map (fn [v]
                         (tick)
                         (resource/reserve! account 1)
                         v)) row))
       source))

(defn- demand-slots [args env kinds]
  ;; A literal or scalar constant goes through pattern substitution. A value
  ;; from a relation must retain its binding when joined in a later pattern.
  (mapv (fn [arg]
          (cond
            (contains? env arg) [(get kinds arg :row) (env arg)]
            (and (not (analyze/free-var? arg)) (not= '_ arg)) [:const arg]))
        args))

(defn- row-context [base env kinds]
  ;; Provenance follows the parameter through renaming and recursive calls.
  ;; A tuple read from a datom is never a caller-supplied lookup reference.
  (let [vars (vec (remove #(= :const (get kinds %)) (keys env)))]
    (assoc base
           :datahike.query/lookup-vars (into #{} (filter #(= :lookup (get kinds %))) vars)
           :consts (apply dissoc env vars)
           :rels (if (seq vars)
                   [(rel/->Relation (zipmap vars (range)) [(to-array (map env vars))])]
                   []))))

(defn- bind-answer [env args answer]
  (reduce (fn [bindings [arg value]]
            (if (analyze/free-var? arg)
              (if (contains? bindings arg)
                (if (a= (bindings arg) value) bindings (reduced nil))
                (assoc bindings arg value))
              bindings))
          env (map vector args answer)))

(defn solve
  "Query-local demand tables for one implicit source. A new call starts its
   branches once. Subscribers consume both previously and subsequently
   published answers. The work queue keeps recursive paths off the host stack.

   `eval-clause` returns nil for a clause that has to wait for a variable;
   `prepare-body` notes on the clauses of a branch what they wait for."
  [context [root & root-args] {:keys [eval-clause prepare-body collect]}]
  (let [rules (:rules context)
        tables (volatile! {})
        prepared (volatile! {})
        branches (fn [rule]
                   (or (get @prepared rule)
                       (let [bs (mapv (fn [[head & body]]
                                        [(vec (analyze/rule-params head)) (prepare-body body)])
                                      (rules rule))]
                         (vswap! prepared assoc rule bs)
                         bs)))
        work (volatile! [])
        deferred? (volatile! false)
        account (resource/account :recursive-rule)
        binding-key (binding-key-fn account)
        tick (cancel/ticker)
        db? (dbu/db? rel/*implicit-source*)
        source (if db? rel/*implicit-source* (collection-rows rel/*implicit-source* account tick))
        vars (vec (distinct (filter analyze/free-var? root-args)))
        inputs (filterv (rel/context-bound-vars context) vars)
        outputs (volatile! {})
        root-kinds (merge (zipmap (:datahike.query/lookup-vars context) (repeat :lookup))
                          (zipmap (keys (:consts context)) (repeat :const)))
        stats (when (:stats context) (volatile! []))
        base (cond-> (assoc context :rels [] :consts {})
               db? (assoc ::datom-row (datom-row-fn account))
               stats (assoc :stats []))]
    (letfn [(enqueue! [task]
              (when account (resource/check-size! :recursive-work (inc (count @work))))
              (vswap! work conj task))
            (publish! [key answer]
              (let [answer-key (mapv binding-key answer)]
                (when-not (contains? (get-in @tables [key :answers]) answer-key)
                  (resource/reserve! account (resource/rows-slots 2 (count answer)))
                  (vswap! tables assoc-in [key :answers answer-key] answer)
                  (doseq [resume (get-in @tables [key :subscribers])]
                    (tick)
                    (enqueue! #(resume answer))))))
            (request! [rule args env kinds root-call? resume]
              (let [slots (demand-slots args env kinds)
                    key [rule (mapv (fn [[kind value]] (when kind [kind (binding-key value)])) slots)]
                    fresh? (not (contains? @tables key))]
                (when fresh?
                  (resource/reserve! account (resource/tuple-slots (count slots)))
                  (vswap! tables assoc key {:answers {} :subscribers []})
                  (doseq [[params body] (branches rule)]
                    (let [_ (when-not (= (count params) (count args))
                              (throw (ex-info "Wrong number of rule arguments" {:error :query/rules :rule rule})))
                          seeds (keep (fn [[param slot]] (when slot [param slot])) (map vector params slots))
                          bindings (into {} (map (fn [[param [_ value]]] [param value])) seeds)
                          kinds (into {} (map (fn [[param [kind]]] [param kind])) seeds)]
                      (enqueue! #(advance! key params bindings kinds body 0)))))
                ;; All root demands are seeded before work runs. Equal root
                ;; keys therefore already have the same output subscriber.
                (when (or fresh? (not root-call?))
                  (resource/reserve! account (resource/tuple-slots (count env)))
                  (vswap! tables update-in [key :subscribers] conj resume)
                  (doseq [answer (vals (get-in @tables [key :answers]))]
                    (tick)
                    (enqueue! #(resume answer))))))
            ;; `waiting` clauses at the end could not run with the bindings in `env`.
            (advance! [key params env kinds clauses waiting]
              (cond
                (empty? clauses)
                (publish! key (mapv env params))

                ;; The enclosing conjunction can still supply a required
                ;; argument. Discard partial answers for this attempt.
                (= waiting (count clauses))
                (vreset! deferred? true)

                :else
                (let [[clause & remaining] clauses
                      postpone #(enqueue! (fn [] (advance! key params env kinds (concat remaining [clause]) (inc waiting))))]
                  (if (contains? rules (first clause))
                    (let [[r & args] clause]
                      (if (every? #(contains? env %) (analyze/required-call-vars (rules r) args))
                        (request! r args env kinds false
                                  (fn [answer]
                                    (when-let [bindings (bind-answer env args answer)]
                                      (advance! key params bindings kinds remaining 0))))
                        (postpone)))
                    (let [result (binding [rel/*implicit-source* source]
                                   (eval-clause (row-context base env kinds) clause))]
                      #?(:clj (accept! key params kinds remaining result postpone)
                         :cljs (if (pa/async-expr? result)
                                 (async
                                  (let [ctx (pa/await result)]
                                    ((:within (:datahike.query/scope context)) accept! key params kinds remaining ctx postpone)))
                                 (accept! key params kinds remaining result postpone))))))))
            (accept! [key params kinds remaining result postpone]
              (if (nil? result)
                (postpone)
                (let [bound (vec (rel/context-bound-vars result))]
                  (when stats (vswap! stats into (:stats result)))
                  (reduce (fn [_ row]
                            (tick)
                            (enqueue! #(advance! key params (zipmap bound row) kinds remaining 0)))
                          nil (collect result bound)))))
            (finish []
              (when-not @deferred?
                (cond-> (update context :rels rel/collapse-rels
                                (rel/->Relation (zipmap vars (range)) (vec (vals @outputs))))
                  stats (assoc :tmp-stats {:type :rule :demands (count @tables) :branches @stats}))))]
      (reduce (fn [_ row]
                (tick)
                (let [env (zipmap inputs row)]
                  (request! root root-args env root-kinds true
                            (fn [answer]
                              (when-let [bindings (bind-answer env root-args answer)]
                                (let [tuple (mapv bindings vars)
                                      key (mapv binding-key tuple)]
                                  (when-not (contains? @outputs key)
                                    (resource/reserve! account (resource/rows-slots 2 (count tuple)))
                                    (vswap! outputs assoc key (to-array tuple)))))))))
              nil (collect context inputs))
      ;; Every queued task consumes at most one clause. Resume the same
      ;; demand table after that read, without replaying subscriptions.
      (let [within #?(:cljs (:within (:datahike.query/scope context)) :clj nil)]
        (async+sync
         #?(:clj true :cljs (nil? within))
         (loop []
           (if-let [task (and (not @deferred?) (peek @work))]
             (do
               (vswap! work pop)
               (cond
                 #?@(:cljs [within (let [result (within task)]
                                     (when (pa/async-expr? result) (pa/await result)))])
                 :else (do (cancel/check!) (task)))
               (recur))
             (if within (within finish) (finish)))))))))
