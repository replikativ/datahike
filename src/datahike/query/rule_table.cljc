(ns ^:no-doc datahike.query.rule-table
  (:require [datahike.array :refer [a= wrap-comparable]]
            [datahike.query.analyze :as analyze]
            [datahike.query.cancel :as cancel]
            [datahike.query.plan :as plan]
            [datahike.query.relation :as rel]
            [datahike.query.resource :as resource]))

(defn- positive-branch? [rules allowed [head & body]]
  (let [params (analyze/rule-params head)
        body-vars (into (set (analyze/required-rule-params head))
                        (comp cat (filter analyze/free-var?)) body)]
    (and (every? analyze/free-var? params)
         (= (count params) (count (set params)))
         (every? body-vars params)
         (every? (fn [clause]
                   (if (contains? rules (first clause))
                     (contains? allowed (first clause))
                     (and (analyze/data-pattern? clause)
                          (= :pattern (:type (analyze/classify-clause clause))))))
                 body))))

(defn tabled-rules
  "Find recursive predicates whose entire dependency closure uses positive
   datom patterns and direct rule calls. A helper outside the recursive
   component can participate if its own branches satisfy the same contract."
  [rules]
  (let [recursive (keep (fn [[name info]] (when (:recursive? info) name))
                        (plan/compute-rule-sccs rules))]
    (when (seq recursive)
      (loop [allowed (set (keys rules))]
        (let [eligible (into #{} (filter #(every? (partial positive-branch? rules allowed) (rules %))) allowed)]
          (if (= allowed eligible)
            (into #{} (filter eligible) recursive)
            (recur eligible)))))))

(defn- demand-slots [args env const-vars]
  ;; A literal or scalar constant goes through pattern substitution. A value
  ;; from a relation must retain its binding when joined in a later pattern.
  (mapv (fn [arg]
          (cond
            (contains? env arg) [(if (const-vars arg) :const :row) (env arg)]
            (and (not (analyze/free-var? arg)) (not= '_ arg)) [:const arg]))
        args))

(defn- row-context [base env const-vars]
  (let [vars (vec (remove const-vars (keys env)))]
    (assoc base
           :consts (select-keys env const-vars)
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
        work (volatile! [])
        deferred? (volatile! false)
        account (resource/account :recursive-rule)
        tick (cancel/ticker)
        vars (vec (distinct (filter analyze/free-var? root-args)))
        inputs (filterv (rel/context-bound-vars context) vars)
        outputs (volatile! {})
        root-constants (set (keys (:consts context)))
        stats (when (:stats context) (volatile! []))
        base (cond-> (assoc context :rels [] :consts {}) stats (assoc :stats []))]
    (letfn [(enqueue! [task]
              (when account (resource/check-size! :recursive-work (inc (count @work))))
              (vswap! work conj task))
            (publish! [key answer]
              (let [answer-key (mapv wrap-comparable answer)]
                (when-not (contains? (get-in @tables [key :answers]) answer-key)
                  (resource/reserve! account (resource/tuple-slots (count answer)))
                  (vswap! tables assoc-in [key :answers answer-key] answer)
                  (doseq [resume (get-in @tables [key :subscribers])]
                    (tick)
                    (enqueue! #(resume answer))))))
            (request! [rule args env const-vars resume]
              (let [slots (demand-slots args env const-vars)
                    key [rule (mapv (fn [[kind value]] (when kind [kind (wrap-comparable value)])) slots)]
                    fresh? (not (contains? @tables key))]
                (when fresh?
                  (resource/reserve! account (resource/tuple-slots (count slots)))
                  (vswap! tables assoc key {:answers {} :subscribers []})
                  (doseq [[head & body] (rules rule)]
                    (let [params (vec (analyze/rule-params head))
                          _ (when-not (= (count params) (count args))
                              (throw (ex-info "Wrong number of rule arguments" {:error :query/rules :rule rule})))
                          seeds (keep (fn [[param slot]] (when slot [param slot])) (map vector params slots))
                          bindings (into {} (map (fn [[param [_ value]]] [param value])) seeds)
                          constants (into #{} (keep (fn [[param [kind]]] (when (= kind :const) param))) seeds)]
                      (enqueue! #(advance! key params bindings constants body)))))
                (resource/reserve! account 1)
                (vswap! tables update-in [key :subscribers] conj resume)
                (doseq [answer (vals (get-in @tables [key :answers]))]
                  (tick)
                  (enqueue! #(resume answer)))))
            (advance! [key params env const-vars clauses]
              (if (empty? clauses)
                (publish! key (mapv env params))
                (let [ready? (fn [[r & args]]
                               (every? #(contains? env %)
                                       (analyze/required-call-vars (rules r) args)))
                      [pending [clause & more]] (split-with (complement ready?) clauses)
                      remaining (concat pending more)]
                  (cond
                    ;; The enclosing conjunction can still supply a required
                    ;; argument. Discard partial answers for this attempt.
                    (nil? clause) (vreset! deferred? true)

                    (contains? rules (first clause))
                    (let [[r & args] clause]
                      (request! r args env const-vars
                                (fn [answer]
                                  (when-let [bindings (bind-answer env args answer)]
                                    (advance! key params bindings const-vars remaining)))))
                    :else
                    (let [result (eval-pattern (row-context base env const-vars) clause)
                          bound (vec (rel/context-bound-vars result))]
                      (when stats (vswap! stats into (:stats result)))
                      (reduce (fn [_ row]
                                (tick)
                                (enqueue! #(advance! key params (zipmap bound row) const-vars remaining)))
                              nil (collect result bound)))))))]
      (reduce (fn [_ row]
                (tick)
                (let [env (zipmap inputs row)]
                  (request! root root-args env root-constants
                            (fn [answer]
                              (when-let [bindings (bind-answer env root-args answer)]
                                (let [tuple (mapv bindings vars)
                                      key (mapv wrap-comparable tuple)]
                                  (when-not (contains? @outputs key)
                                    (resource/reserve! account (resource/tuple-slots (count tuple)))
                                    (vswap! outputs assoc key (to-array tuple)))))))))
              nil (distinct (collect context inputs)))
      (loop []
        (when-let [task (and (not @deferred?) (peek @work))]
          (cancel/check!)
          (vswap! work pop)
          (task)
          (recur)))
      (when-not @deferred?
        (cond-> (update context :rels rel/collapse-rels
                        (rel/->Relation (zipmap vars (range)) (vec (vals @outputs))))
          stats (assoc :tmp-stats {:type :rule :demands (count @tables) :branches @stats}))))))
