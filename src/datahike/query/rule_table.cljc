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

(defn- filter-clause?
  "A clause that binds nothing: a predicate or a negation."
  [clause]
  (contains? #{:predicate :not :not-join} (:type (analyze/classify-clause clause))))

(defn- clause-vars [clause]
  (into #{} (filter analyze/free-var?) (tree-seq sequential? seq clause)))

(defn- binding-vars
  "The variables that the clauses of `branch` bind, or its caller has to."
  [rules [head & body]]
  (into (set (analyze/required-rule-params head))
        (comp (remove #(and (not (contains? rules (first %))) (filter-clause? %)))
              cat
              (filter analyze/free-var?))
        body))

(defn- filter-inputs
  "The variables a filter has to find bound. The others of a plain `not` are
   local to it."
  [bound clause]
  (case (:type (analyze/classify-clause clause))
    :predicate (clause-vars clause)
    :not       (into #{} (filter bound) (clause-vars clause))
    :not-join  (clause-vars (second clause))))

(defn- tabled-branch?
  "Can the tables evaluate `branch`? It may hold patterns, calls of `allowed`
   rules, and filters. A negation may not reach back into `group`, whose
   answers are still incomplete when it runs."
  [rules group allowed [head & body :as branch]]
  (let [params (analyze/rule-params head)
        bound (binding-vars rules branch)]
    (and (every? analyze/free-var? params)
         (= (count params) (count (set params)))
         (every? bound params)
         (every? (fn [clause]
                   (cond
                     (contains? rules (first clause)) (allowed (first clause))
                     (filter-clause? clause) (let [inputs (filter-inputs bound clause)]
                                               (and (seq inputs)
                                                    (every? bound inputs)
                                                    (not (reaches? rules group clause))))
                     :else (and (analyze/data-pattern? clause)
                                (= :pattern (:type (analyze/classify-clause clause))))))
                 body))))

(defn tabled-rule-predicate
  "Analyze only rules reachable from an invoked rule. A recursive group and
   its dependencies must all use branches that the tables can evaluate. Cache
   each visited group's decision for the lifetime of these query inputs."
  [rules]
  (let [decisions (volatile! {})]
    (fn [root]
      (when-not (contains? @decisions root)
        (doseq [group (graph/components rules [root])]
          (let [allowed #(or (contains? group %) (:supported? (get @decisions %)))
                supported? (every? (fn [r] (every? (partial tabled-branch? rules group allowed) (rules r))) group)
                decision {:supported? supported? :tabled? (and supported? (graph/recursive-group? rules group))}]
            (vswap! decisions into (map #(vector % decision)) group))))
      (:tabled? (get @decisions root)))))

(defn- prepare-branch
  "`[params body]`, where each clause notes the variables it has to wait for."
  [rules [head & body :as branch]]
  (let [bound (binding-vars rules branch)]
    [(vec (analyze/rule-params head))
     (mapv (fn [[r & args :as clause]]
             (let [inputs (cond
                            (contains? rules r) (analyze/required-call-vars (rules r) args)
                            (filter-clause? clause) (filter-inputs bound clause))]
               (cond-> clause (seq inputs) (vary-meta assoc ::inputs inputs))))
           body)]))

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
   published answers. The work queue keeps recursive paths off the host stack."
  [context [root & root-args] eval-pattern collect]
  (let [rules (:rules context)
        tables (volatile! {})
        prepared (volatile! {})
        branches (fn [rule]
                   (or (get @prepared rule)
                       (let [bs (mapv #(prepare-branch rules %) (rules rule))]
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
                      (enqueue! #(advance! key params bindings kinds body)))))
                ;; All root demands are seeded before work runs. Equal root
                ;; keys therefore already have the same output subscriber.
                (when (or fresh? (not root-call?))
                  (resource/reserve! account (resource/tuple-slots (count env)))
                  (vswap! tables update-in [key :subscribers] conj resume)
                  (doseq [answer (vals (get-in @tables [key :answers]))]
                    (tick)
                    (enqueue! #(resume answer))))))
            (advance! [key params env kinds clauses]
              (if (empty? clauses)
                (publish! key (mapv env params))
                (let [ready? (fn [clause]
                               (every? #(contains? env %) (::inputs (meta clause))))
                      [pending [clause & more]] (split-with (complement ready?) clauses)
                      remaining (concat pending more)]
                  (cond
                    ;; The enclosing conjunction can still supply a required
                    ;; argument. Discard partial answers for this attempt.
                    (nil? clause) (vreset! deferred? true)

                    (contains? rules (first clause))
                    (let [[r & args] clause]
                      (request! r args env kinds false
                                (fn [answer]
                                  (when-let [bindings (bind-answer env args answer)]
                                    (advance! key params bindings kinds remaining)))))
                    :else
                    (let [result (binding [rel/*implicit-source* source]
                                   (eval-pattern (row-context base env kinds) clause))]
                      #?(:clj (accept! key params kinds remaining result)
                         :cljs (if (pa/async-expr? result)
                                 (async
                                  (let [ctx (pa/await result)]
                                    ((:within (:datahike.query/scope context)) accept! key params kinds remaining ctx)))
                                 (accept! key params kinds remaining result))))))))
            (accept! [key params kinds remaining result]
              (if (nil? result)
                (vreset! deferred? true)
                (let [bound (vec (rel/context-bound-vars result))]
                  (when stats (vswap! stats into (:stats result)))
                  (reduce (fn [_ row]
                            (tick)
                            (enqueue! #(advance! key params (zipmap bound row) kinds remaining)))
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
      ;; Every queued task consumes at most one pattern or filter. Resume the same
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
