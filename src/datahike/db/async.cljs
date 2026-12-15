(ns datahike.db.async
  "Suspendable reads on a database value. View processing precedes demand."
  (:require [datahike.constants :refer [e0 tx0 emax txmax]]
            [datahike.db :refer [DB FilteredDB]]
            [datahike.db.interface :as dbi]
            [datahike.db.utils :as dbu]
            [datahike.index.interface :as di]
            [is.simm.partial-cps.async :refer [await] :refer-macros [async]]
            [is.simm.partial-cps.sequence :as ps]))

(defn datoms
  "Read a bounded prefix. Entity and reference components must already be
   resolved to numeric IDs. Apply the view before counting visible datoms."
  ([view index components limit] (datoms view index components limit nil))
  ([view index components limit check!]
   (async
    (when check! (check!))
    (let [db (if (instance? FilteredDB view) (.-unfiltered-db ^FilteredDB view) view)]
      (when-not (instance? DB db)
        (throw (ex-info "Unsupported asynchronous database view" {:error :query/unsupported-async})))
      (let [ctx (dbi/-search-context view)
            xf (cond-> (or (dbi/context-xform ctx) identity)
                 limit (comp (take limit)))
            xf (if check! (comp (map (fn [d] (check!) d)) xf) xf)
            from (dbu/components->pattern db index components e0 tx0)
            to (dbu/components->pattern db index components emax txmax)]
        (await (ps/into [] xf (await (di/-slice-async (get db index) from to index)))))))))

(defn entid-strict [db eid read-async]
  (async
   (if (dbu/numeric-entid? eid)
     eid
     (dbu/require-entid eid (await (dbu/lookup-entid db eid nil read-async)) nil))))
