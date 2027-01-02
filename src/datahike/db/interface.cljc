(ns datahike.db.interface
  (:require [datahike.constants :as c]
            [replikativ.logging :as log]
            #?(:cljs [is.simm.partial-cps.async :refer [await] :refer-macros [async]])))

;; Database Protocols

(defrecord SearchContext [historical temporal timepred xform currentdb])

(def base-context
  (map->SearchContext
   {:historical false
    :temporal false
    :timepred nil
    :xform nil
    :currentdb nil}))

(defn context-historical? [^SearchContext c]
  (.-historical c))

(defn context-temporal? [^SearchContext c]
  (.-temporal c))

(defn context-time-pred [^SearchContext c]
  (.-timepred c))

(defn context-xform [^SearchContext c]
  (.-xform c))

(defn context-current-db [^SearchContext c]
  (.-currentdb c))

(defn context-set-current-db-if-not-set [^SearchContext c db]
  (if (nil? (.-currentdb c))
    (SearchContext. (.-historical c)
                    (.-temporal c)
                    (.-timepred c)
                    (.-xform c)
                    db)
    c))

(defn- extend-pred [pred added-pred]
  (if (nil? pred)
    added-pred
    (fn [x] (and (pred x) (added-pred x)))))

(defn context-with-temporal-timepred [^SearchContext c timepred]
  (SearchContext. (.-historical c)
                  true
                  (extend-pred (.-timepred c) timepred)
                  (.-xform c)
                  (.-currentdb c)))

(defn nil-comp [a b]
  (cond
    (nil? a) b
    (nil? b) a
    :else (comp a b)))

(defn context-with-xform-after [^SearchContext c xform]
  (SearchContext. (.-historical c)
                  (.-temporal c)
                  (.-timepred c)
                  (nil-comp (.-xform c) xform)
                  (.-currentdb c)))

(defn context-with-history [^SearchContext c]
  (SearchContext. true
                  true
                  (.-timepred c)
                  (.-xform c)
                  (.-currentdb c)))

(defprotocol ISearch
  (-search-context [data])
  (-search [data pattern context])
  (-batch-search [data pattern-mask batch-fn context]))

(defn search [data pattern]
  (-search data pattern (-search-context data)))

(defn batch-search [data pattern-mask batch-fn final-xform]
  (-batch-search data
                 pattern-mask
                 batch-fn
                 (context-with-xform-after (-search-context data)
                                           final-xform)))

(defprotocol IIndexAccess
  (-datoms [db index components context])
  (-seek-datoms [db index components context])
  (-rseek-datoms [db index components context])
  (-index-range [db attr start end context]))

#?(:cljs
   (defn with-async-filter [combined prev pred db]
     (let [left (::async-pred (meta prev))
           right (::async-pred (meta pred))]
       (if (or left right)
         (with-meta combined
           {::async-pred (fn [d opts]
                           (async
                            (and (if left (await (left d opts)) (or (nil? prev) (prev d)))
                                 (if right (await (right db d opts)) (pred db d)))))})
         combined))))

#?(:cljs
   (defn- read-context [db xf opts]
     ;; Keep consumer demand separate so a suspending predicate can run
     ;; after time selection and before the first counted result.
     (assoc (context-with-xform-after (-search-context db) xf)
            ::read-opts opts ::output-xf xf)))

(defn datoms
  "Read an index prefix through the database view. Internal CLJS callers
   can pass {:sync? false} with resolved components to collect visible
   datoms asynchronously. A limit counts only datoms passing the view."
  ([db index components]
   (-datoms db index components (-search-context db)))
  #?(:cljs
     ([db index components {:keys [sync? limit] :as opts}]
      (let [xf (when limit (take limit))]
        (-datoms db index components
                 (if (false? sync?)
                   (read-context db xf opts)
                   (context-with-xform-after (-search-context db) xf)))))))

#?(:cljs
   (defn scan
     "Reduce a bounded asynchronous query scan after the view has selected
      its visible datoms. The physical index bounds are already resolved."
     [db index from to xf opts]
     (-datoms db index [] (assoc (read-context db xf opts) ::bounds [from to]))))

(defn seek-datoms [db index components]
  (-seek-datoms db index components (-search-context db)))

(defn rseek-datoms [db index components]
  (-rseek-datoms db index components (-search-context db)))

(defn index-range [db attr start end]
  (-index-range db attr start end (-search-context db)))

(defprotocol IDB
  (-schema [db])
  (-rschema [db])
  (-system-entities [db])
  (-attrs-by [db property])
  (-max-tx [db])
  (-max-t [db])
  (-entity-count [db] "How many entities were allocated, for estimates.")
  (-temporal-index? [db]) ;;deprecated
  (-keep-history? [db])
  (-config [db])
  (-ref-for [db a-ident] "The id of the entity that has or had the name `a-ident`, or nil.")
  (-ident-for [db a-ref] "The name of the entity `a-ref`, or nil.")
  (-renamed? [db] "Is there an entity with an earlier name?"))

(defprotocol IHistory
  (-time-point [db])
  (-origin [db]))

(defprotocol ISecondaryView
  "Expose secondary generations through database views without treating those
   views as maps.

   `FilteredDB` deliberately rejects map lookup, while history/as-of/since
   wrappers do not own a `:secondary-indices` field.  Query execution must
   nevertheless preserve the wrapper's semantics instead of silently losing
   the index or reading the current generation as if it represented history.

   The returned map contains:

     :indices         the committed secondary generation map
     :system          {:mode :current|:history|:as-of|:since, ...}
     :filtered-depth  number of FilteredDB predicates around the source

   Filter provenance is carried in database metadata rather than inferred from
   `:filtered-depth`, because `datahike.core/filter` deliberately flattens
   nested FilteredDBs into one wrapper.

   This protocol describes the database view only.  Whether an adapter can
   execute that view is decided by `datahike.index.secondary`."
  (-secondary-view [db]))

(defn ident-for [db a-ref missing-strategy]
  (or (-ident-for db a-ref)
      (case missing-strategy
        :error-on-missing (throw (ex-info (str "Bad entity attribute " a-ref ": this database has no attribute with that id")
                                          {:error :attribute/unknown :attribute a-ref}))
        :allow-missing nil)))

(defn ref-for
  "The id of the attribute `a-ident`. `missing-strategy` says what to do when
   `db` has no such attribute. nil is no answer for a search, where it stands
   for every attribute:

     `:error-on-missing`  throw
     `:no-match`          an id that no datom has
     `:allow-missing`     nil"
  [db a-ident missing-strategy]
  (or (-ref-for db a-ident)
      (when (= :closed (:schema-mode (-config db)))
        (log/warn :datahike/attribute-not-found {:attribute a-ident}))
      (case missing-strategy
        :error-on-missing (throw (ex-info "Attribute not found"
                                          {:error :db/unknown-attribute
                                           :attribute a-ident}))
        :no-match c/no-attribute
        :allow-missing nil)))

(defn current-ident
  "What the attribute or other entity called `a-ident` is called now: an earlier
   name stands for it until another entity takes that name. `a-ident` itself if
   nothing has it."
  [db a-ident]
  (or (when (-renamed? db)
        (when-some [e (-ref-for db a-ident)]
          (-ident-for db e)))
      a-ident))
