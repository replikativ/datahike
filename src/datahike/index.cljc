(ns ^:no-doc datahike.index
  (:refer-clojure :exclude [-persistent! -flush -count -seq])
  (:require [datahike.index.interface :as di]
            [datahike.index.persistent-set]))

;; Aliases for protocol functions

(def -all di/-all)
(def -seq di/-seq)
(def -count di/-count)
(def -insert di/-insert)
(def -temporal-insert di/-temporal-insert)
(def -upsert di/-upsert)
(def -temporal-upsert di/-temporal-upsert)
(def -remove di/-remove)
(def -erase di/-erase)
(def -slice di/-slice)
(def -count-slice di/-count-slice)
(def -has-subtree-counts? di/-has-subtree-counts?)
(def -rslice di/-rslice)
(def -lookup-prefix di/-lookup-prefix)
#?(:cljs (def -lookup-ge di/-lookup-ge))
(def -flush di/-flush)
(def -transient di/-transient)
(def -persistent! di/-persistent!)
(def -mark di/-mark)
(def -root-node di/-root-node)
(def -held-root di/-held-root)
(def -seed-root! di/-seed-root!)
(def -warm! di/-warm!)

;; EXPERIMENTAL warm helpers, re-exported so a caller of `-warm!` can build the
;; empty report and the sync/async shape without reaching into the interface ns.
(def default-warm-budget di/default-warm-budget)
(def zero-warm-report di/zero-warm-report)
(def warm-result di/warm-result)

;; Aliases for multimethods

(def empty-index di/empty-index)
(def init-index di/init-index)
(def add-konserve-handlers di/add-konserve-handlers)
(def konserve-backend di/konserve-backend)
(def default-index-config di/default-index-config)
(def with-storage di/with-storage)

;; Other functions

(def index-types (keys (methods empty-index)))
