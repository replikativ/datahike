(ns ^:no-doc datahike.store-keys
  "The keys under which a Datahike store holds its objects.

       [:header]         the store header
       [:branches]       the names of the branches
       [:branch name]    the head of a branch
       [:commit id]      a commit record
       [:schema id]      the schema that commits name by `:schema-meta-key`
       [:gc-roots]       the registry of GC roots
       [:gc-root id]     the record of a GC root

   An index node has a bare UUID, a root of an index included. So do the objects under
   `:db.type/store-ref` values, and what secondary indexes store is under keys of their own.

   The header, the branches, the heads and the registry of GC roots change. Nothing else is
   written again under a key that it had.")

(def header [:header])
(def branches [:branches])
(defn branch [name] [:branch name])
(defn commit [id] [:commit id])
(defn schema [id] [:schema id])
(def gc-roots [:gc-roots])
(defn gc-root [id] [:gc-root id])

(defn named
  "The key of what `x` names, the head of a branch or a commit."
  [x]
  (if (uuid? x) (commit x) (branch x)))
