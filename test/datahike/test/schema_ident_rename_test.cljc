(ns datahike.test.schema-ident-rename-test
  "Renaming an attribute: when it is allowed, and what it means when it is.

   Two independent things are pinned here.

   `update-schema` must be TOTAL on a repeated `:db/ident` assertion. It stores a
   POINTER at `[:schema e] -> ident`, and its `:db/ident` branch used to `merge`
   into `(schema e)` without following it — so a second `:db/ident` for the same
   entity met a keyword where a map belongs and threw ClassCastException. That
   made the outcome depend on the CALLER's datom ORDER, which no caller controls:
   a retraction clears the pointer, so retract-before-assert survived and
   assert-before-retract did not.

   Whether a rename is ALLOWED is separate, and turns on `:attribute-refs?`,
   because that is what decides whether a datom names its attribute by keyword or
   by entity id — i.e. whether the data can follow the rename at all.

   `.cljc` but deliberately NOT listed in `nodejs_test.cljs`, and that is a
   claim rather than an oversight: unlike the binding-seam law — where a CLJS
   merge kernel was a genuine twin that kept the old behaviour while every JVM
   run stayed green — neither fix here has a platform arm. `update-schema`'s
   pointer resolution is a map lookup and `validate-ident-renames!` is a config
   read plus an index slice, identical on both runtimes. If a cljs arm ever
   appears in either, this namespace should be converted to `deftest-async` and
   registered."
  (:require
   [clojure.test :as t :refer [is deftest testing]]
   [datahike.api :as d]
   [datahike.test.utils :as utils]))

(defn- cfg [attribute-refs?]
  {:store {:backend :memory :id #?(:clj (java.util.UUID/randomUUID) :cljs (random-uuid))}
   :keep-history? true
   :schema-flexibility :write
   :attribute-refs? attribute-refs?})

(defn- with-conn [attribute-refs? f]
  (let [c (cfg attribute-refs?)]
    (d/create-database c)
    (let [conn (d/connect c)]
      (try (f conn) (finally (d/release conn))))))

(defn- declare-attr! [conn]
  (d/transact conn [{:db/ident :test/name
                     :db/valueType :db.type/string
                     :db/cardinality :db.cardinality/one}])
  (:db/id (d/entity @conn :test/name)))

(defn- rename-tx [aid order]
  (case order
    :map     [{:db/id aid :db/ident :test/renamed}]
    :add     [[:db/add aid :db/ident :test/renamed]]
    :ret-add [[:db/retract aid :db/ident :test/name]
              [:db/add aid :db/ident :test/renamed]]
    :add-ret [[:db/add aid :db/ident :test/renamed]
              [:db/retract aid :db/ident :test/name]]))

(defn- root-ex-data
  "The ex-data of the DEEPEST cause that carries any — the writer wraps a
   transaction failure in its own `:datahike/write-error`, so the outermost
   ex-data describes the wrapper rather than the refusal."
  [e]
  #?(:clj  (loop [x e, found (ex-data e)]
             (if-let [c (.getCause x)]
               (recur c (or (ex-data c) found))
               (or (ex-data x) found)))
     :cljs (ex-data e)))

(defn- rename-error
  "nil when the rename succeeded, else the ex-data of the refusal."
  [conn aid order]
  (try (d/transact conn (rename-tx aid order)) nil
       (catch #?(:clj Exception :cljs :default) e
         (or (root-ex-data e) {:error :unknown}))))

(defn- rename-error-tx
  "nil when `tx` succeeded, else the ex-data of the refusal."
  [conn tx]
  (try (d/transact conn tx) nil
       (catch #?(:clj Exception :cljs :default) e
         (or (root-ex-data e) {:error :unknown}))))

(deftest rename-always-reaches-a-decision
  (testing "every datom order either succeeds or REFUSES; none fails incidentally"
    (doseq [refs? [false true]
            order [:add :ret-add :add-ret]]
      (with-conn refs?
        (fn [conn]
          (let [aid (declare-attr! conn)]
            (d/transact conn [{:db/id 1000 :test/name "hello"}])
            ;; Asserted on the CONTRACT rather than on an exception class: a
            ;; refusal is an ex-info carrying `:error :transact/schema`, while
            ;; the bug was a ClassCastException escaping `merge` — which carries
            ;; no ex-data at all. That distinction is the one that matters and it
            ;; is the same on both runtimes, where the exception CLASS is not
            ;; (cljs raises a protocol-dispatch error, not a cast error).
            (let [outcome (try (d/transact conn (rename-tx aid order)) ::ok
                               (catch #?(:clj Exception :cljs :default) e
                                 (:error (root-ex-data e))))]
              (is (contains? #{::ok :transact/schema} outcome)
                  (str "attribute-refs? " refs? ", order " order
                       " failed incidentally rather than deciding: "
                       (pr-str outcome))))))))))

(deftest rename-refused-without-attribute-refs
  (testing "the attribute keyword IS the storage key, so a rename would split the data"
    (doseq [order [:add :ret-add :add-ret]]
      (with-conn false
        (fn [conn]
          (let [aid (declare-attr! conn)]
            (d/transact conn [{:db/id 1000 :test/name "hello"}])
            (let [err (rename-error conn aid order)]
              (is (some? err) (str "order " order " should be refused"))
              (is (= :transact/schema (:error err))))))))))

(deftest rename-of-an-unused-attribute-is-allowed
  (testing "nothing to split when no datom carries the old keyword"
    (with-conn false
      (fn [conn]
        (let [aid (declare-attr! conn)]
          (is (nil? (rename-error conn aid :add)))
          (d/transact conn [{:db/id 1000 :test/renamed "ok"}])
          (is (= #{["ok"]} (d/q '[:find ?v :where [1000 :test/renamed ?v]] @conn))))))))

(deftest rename-carries-the-data-under-attribute-refs
  (testing "datoms name the attribute by ENTITY id, so the rename is meaningful"
    (doseq [order [:map :add :ret-add :add-ret]]
      (with-conn true
        (fn [conn]
          (let [aid (declare-attr! conn)]
            (d/transact conn [{:db/id 1000 :test/name "hello"}])
            (is (nil? (rename-error conn aid order))
                (str "order " order " should be allowed under :attribute-refs?"))
            (is (= #{["hello"]}
                   (d/q '[:find ?v :where [1000 :test/renamed ?v]] @conn))
                (str "order " order " — existing data must answer to the new name"))
            (is (not (contains? (:schema @conn) :test/name)))
            (is (not (contains? (:ident-ref-map @conn) :test/name)))
            (is (= :test/renamed (get-in @conn [:ref-ident-map aid])))
            ;; the attribute entity is unchanged; only its name moved
            (is (= aid (:db/id (d/entity @conn :test/renamed))))))))))

(deftest renaming-a-composite-s-component-is-refused
  (testing "a composite names its components by ident and cannot change; it
            would stop being derived, so the rename is refused in every order
            and the composite keeps working under the old name"
    (doseq [refs? [true false]
            order [:add :ret-add :add-ret]]
      (with-conn refs?
        (fn [conn]
          (let [aid (declare-attr! conn)
                ctx (str "attribute-refs? " refs? ", order " order)]
            (d/transact conn [{:db/ident :test/n :db/valueType :db.type/long
                               :db/cardinality :db.cardinality/one}
                              {:db/ident :test/pair :db/valueType :db.type/tuple
                               :db/cardinality :db.cardinality/one
                               :db/tupleAttrs [:test/name :test/n]}])
            (let [err (rename-error conn aid order)]
              (is (= :transact/schema (:error err)) ctx)
              (is (= :test/pair (:tuple err)) ctx))
            (d/transact conn [{:db/id 1000 :test/name "hello" :test/n 1}])
            (is (= ["hello" 1] (:test/pair (d/entity @conn 1000))) ctx)))))
    (testing "the composite itself can still be renamed"
      (with-conn true
        (fn [conn]
          (declare-attr! conn)
          (d/transact conn [{:db/ident :test/n :db/valueType :db.type/long
                             :db/cardinality :db.cardinality/one}
                            {:db/ident :test/pair :db/valueType :db.type/tuple
                             :db/cardinality :db.cardinality/one
                             :db/tupleAttrs [:test/name :test/n]}])
          (is (nil? (rename-error conn (:db/id (d/entity @conn :test/pair)) :add)))
          (d/transact conn [{:db/id 1000 :test/name "hello" :test/n 1}])
          (is (= ["hello" 1] (:test/renamed (d/entity @conn 1000))) "renamed to :test/renamed"))))))

(defn- with-composite!
  "`:test/name` and `:test/n` with the composite `:test/pair` over them. The
   attribute id of `:test/name`."
  [conn]
  (let [aid (declare-attr! conn)]
    (d/transact conn [{:db/ident :test/n :db/valueType :db.type/long
                       :db/cardinality :db.cardinality/one}
                      {:db/ident :test/pair :db/valueType :db.type/tuple
                       :db/cardinality :db.cardinality/one
                       :db/tupleAttrs [:test/name :test/n]}])
    aid))

(deftest a-component-keeps-its-name-while-its-composite-exists
  (doseq [refs? [true false]]
    (testing (str "attribute-refs? " refs? ": its ident retracted, to be named later")
      (with-conn refs?
        (fn [conn]
          (let [aid (with-composite! conn)]
            (is (= :test/pair (:tuple (rename-error-tx conn [[:db/retract aid :db/ident :test/name]]))))))))
    (testing (str "attribute-refs? " refs? ": its name handed to another attribute")
      (with-conn refs?
        (fn [conn]
          (let [aid (with-composite! conn)]
            (d/transact conn [{:db/ident :test/other :db/valueType :db.type/string
                               :db/cardinality :db.cardinality/one}])
            (let [oid (:db/id (d/entity @conn :test/other))]
              (is (= :test/pair (:tuple (rename-error-tx conn [[:db/retract aid :db/ident :test/name]
                                                               [:db/retract oid :db/ident :test/other]
                                                               [:db/add oid :db/ident :test/name]])))))))))
    (testing (str "attribute-refs? " refs? ": dropped together with its composite")
      (with-conn refs?
        (fn [conn]
          (let [aid (with-composite! conn)
                pid (:db/id (d/entity @conn :test/pair))]
            (is (nil? (rename-error-tx conn [[:db/retractEntity pid] [:db/retractEntity aid]])))))))))

(deftest the-refusal-names-the-composite-by-its-current-name
  (with-conn true
    (fn [conn]
      (let [aid (with-composite! conn)]
        (d/transact conn [[:db/add (:db/id (d/entity @conn :test/pair)) :db/ident :test/pp]])
        (let [err (rename-error conn aid :add)]
          (is (= :test/pp (:tuple err)))
          (is (= aid (:entity-id err))))))))

(deftest a-composite-cannot-name-an-old-name
  (testing "a composite naming an alias left in an older database would never be derived"
    (with-conn true
      (fn [conn]
        (let [aid (declare-attr! conn)]
          (d/transact conn [[:db/add aid :db/ident :test/renamed]])
          (let [legacy (utils/with-legacy-ident-alias @conn :test/name :test/renamed)
                err (try (d/db-with legacy [{:db/ident :test/n :db/valueType :db.type/long
                                             :db/cardinality :db.cardinality/one}
                                            {:db/ident :test/pair :db/valueType :db.type/tuple
                                             :db/cardinality :db.cardinality/one
                                             :db/tupleAttrs [:test/name :test/n]}])
                         nil
                         (catch #?(:clj Exception :cljs :default) e (root-ex-data e)))]
            (is (= :transact/schema (:error err)))
            (is (= :test/renamed (:current err)))))))))

(deftest the-guard-follows-composites-by-entity
  (doseq [refs? [true false]]
    (testing (str "attribute-refs? " refs? ": dropped and declared again in one transaction")
      (with-conn refs?
        (fn [conn]
          (let [aid (with-composite! conn)
                pid (:db/id (d/entity @conn :test/pair))]
            (is (nil? (rename-error-tx conn [[:db/retractEntity pid] [:db/retractEntity aid]
                                             {:db/ident :test/name :db/valueType :db.type/string
                                              :db/cardinality :db.cardinality/one}
                                             {:db/ident :test/pair2 :db/valueType :db.type/tuple
                                              :db/cardinality :db.cardinality/one
                                              :db/tupleAttrs [:test/name :test/n]}])))
            (d/transact conn [{:db/id 1000 :test/name "x" :test/n 1}])
            (is (= ["x" 1] (:test/pair2 (d/entity @conn 1000))))))))
    (testing (str "attribute-refs? " refs? ": a composite that was renamed and then dropped
                  no longer holds its components")
      (with-conn refs?
        (fn [conn]
          (let [aid (with-composite! conn)
                pid (:db/id (d/entity @conn :test/pair))]
            (d/transact conn [[:db/add pid :db/ident :test/pp]])
            (d/transact conn [[:db/retractEntity pid]])
            (is (nil? (rename-error conn aid :add))))))))
  (testing "a composite whose own ident was retracted still holds its components"
    (with-conn true
      (fn [conn]
        (let [aid (with-composite! conn)
              pid (:db/id (d/entity @conn :test/pair))]
          (d/transact conn [[:db/retract pid :db/ident :test/pair]])
          (let [err (rename-error conn aid :ret-add)]
            (is (= :transact/schema (:error err)))
            (is (= pid (:tuple err)))))))))

(deftest a-composite-over-an-old-name-can-still-be-renamed
  (testing "one installed before the guard: renaming it is no new definition"
    (with-conn true
      (fn [conn]
        (let [aid (declare-attr! conn)]
          (d/transact conn [{:db/ident :test/n :db/valueType :db.type/long
                             :db/cardinality :db.cardinality/one}
                            {:db/ident :test/pair :db/valueType :db.type/tuple
                             :db/cardinality :db.cardinality/one
                             :db/tupleAttrs [:test/name :test/n]}])
          ;; the state a database renamed before this guard holds
          (with-redefs [datahike.db.transaction/validate-ident-renames! (fn [& _])]
            (d/transact conn [[:db/add aid :db/ident :test/renamed]]))
          (is (nil? (rename-error-tx conn [[:db/add (:db/id (d/entity @conn :test/pair))
                                            :db/ident :test/pp]]))))))))

(deftest an-old-name-of-a-dropped-composite-is-not-a-composite
  (testing "the entity of a renamed and dropped composite reused for another
            composite: its components are held, the old ones are free"
    (doseq [refs? [true false]]
      (with-conn refs?
        (fn [conn]
          (let [aid (with-composite! conn)
                pid (:db/id (d/entity @conn :test/pair))]
            (d/transact conn [{:db/ident :test/other :db/valueType :db.type/string
                               :db/cardinality :db.cardinality/one}])
            (d/transact conn [[:db/add pid :db/ident :test/pp]])
            (d/transact conn [[:db/retractEntity pid]])
            (d/transact conn [{:db/id pid :db/ident :test/q :db/valueType :db.type/tuple
                               :db/cardinality :db.cardinality/one
                               :db/tupleAttrs [:test/other :test/n]}])
            (is (= :test/q (:tuple (rename-error conn (:db/id (d/entity @conn :test/other)) :add)))
                (str "attribute-refs? " refs?))
            (is (nil? (rename-error conn aid :add)) (str "attribute-refs? " refs?))))))))
