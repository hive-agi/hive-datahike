(ns hive-datahike.evidence.store
  "The opt-in Datahike adapter for `hive-test.evidence.port/IEvidenceStore`.

   WHY THIS LIVES HERE AND NOT IN hive-test: hive-test lands on the :test
   classpath of most of the fleet. Declaring a database coordinate there would
   push Datahike onto every one of them for a namespace almost none of them
   load. The adapter belongs to the host that already owns the database, so a
   host selects it at its own composition boundary; nothing in hive-test and
   nothing in the default core KG storage learns that Datahike exists.

   ── public identity vs storage identity ───────────────────────────────────

   `port/fact-key` is the PUBLIC identity and this adapter does not redefine it.
   For a check it is GLOBAL: `[:check <check/id>]`, one identity across plans and
   runs, because a check id is a stable definition.

   Storage is narrower, and deliberately so. The ROW identity is

     [run-id (port/fact-key fact)]

   so TWO RUNS THAT SHARE A CHECK ID BOTH KEEP THEIR SNAPSHOT -- their own
   revision, rank, witnesses and rank ordering -- instead of the later run
   overwriting the earlier one. Demotion (below) is scoped to that storage key,
   which is what makes the guarantee hold. `-facts-of` and `-query` still filter
   by `:fact/run`, so each run reads only its own snapshot and the public answer
   stays the one the portable contract describes.

   ── what is retained, and why it is not the API ───────────────────────────

   Physically every row is its own entity:

     :fact/pk    a fresh UUID per SNAPSHOT  (never a run+key pair -- see below)
     :fact/key   (pr-str (port/fact-key fact))   ; the LOGICAL key
     :fact/run   the run the snapshot belongs to
     :fact/live  true                            ; the live snapshot

   Demotion matches on `[run-id :fact/key]`, so a re-store in run A retires only
   run A's previous snapshot; run B's snapshot of the same `:check/id` is a
   different row and is untouched. A demoted row stays on disk as an inert audit
   row: its attributes, rank, revision and witnesses are all still there.

   Two laws this shape exists to hold, both measured:

     1. Two runs sharing a stable logical check id BOTH retain their snapshots.
     2. Replacement WITHIN a run cannot resurrect a removed attribute.

   Law 2 is why `:fact/pk` is deliberately NOT a run+key pair and NOT
   `:db.unique/identity`: a stable row identity would make a re-store RESOLVE TO
   THE OLD ENTITY and silently keep attributes the caller had dropped --
   measured: a run that re-stored a check without `:check/request` kept the
   stale `:check/request` from two writes earlier. A fresh pk per snapshot makes
   every write a new entity, so a re-store carries exactly the caller's
   attributes, and demotion (not upsert) retires the previous snapshot.

   ── replacement: demote-then-insert, in ONE transaction ───────────────────

   The obvious implementation, `[:db/retractEntity eid]`, is unusable on this
   dependency: with a vector-valued attribute of any length other than exactly 2
   -- and `:check/depends-on` is precisely that --
   Datahike 0.8.1910 raises

     :error :search/pattern
     (Bad format for value in pattern, must be a scalar, nil or a vector of two
     elements.)

   `[:db/retract e a v]` fails the same way, and `[:db/add e a nil]` is refused
   (Cannot store nil as a value). So replacement DEMOTES with a SCALAR
   retraction (`[:db/retract e :fact/live true]`) and inserts the new snapshot in
   the same transaction. Attributes the caller dropped genuinely disappear from
   the live snapshot, which is what \"replaces\" means, and the write is atomic.

   ── what is public, and what is not ───────────────────────────────────────

   `-facts-of` returns the fact AS STORED minus `:db/id`, `:fact/pk`, `:fact/key`
   and `:fact/live`. The public view is therefore exactly `port/stamp`'s output.
   An oracle and an adapter that disagreed about `:db/id` would not be answering
   the same question.

   ── the query: portable grammar, then portable SEMANTICS ──────────────────

   `-query` runs the portable grammar gate FIRST and throws on any problem, so a
   query outside the subset never reaches Datalog: `d/q` would happily accept
   `:or`, `:rules` and unbounded forms this seam does not implement, and answer a
   different question than the one asked. A pattern naming the store's own
   bookkeeping is refused for the same reason.

   A conforming query is then answered by ONE `d/q` on ONE database snapshot with
   two transformations, both here because they are where Datalog and `port/solve`
   genuinely differ:

     1. A `[?v :fact/live true]` guard is appended for every variable in a
        pattern's ENTITY position; without it a demoted snapshot would answer as
        if it were live.

     2. Datalog projects an entity position as an ENTITY ID (a long).
        `port/solve` binds it to the whole FACT MAP. So every find position
        holding an entity-position variable is rewritten, on the same snapshot,
        from the eid to the stripped fact map. Without this the conformance
        property (`:find [?e]`) would compare `#{4}` against
        `#{{:check/id ..}}` and fail -- correctly.

   Joins, literal matching, missing-attribute non-matching, inputs bound by value
   and the anti-join all fall out of Datalog unchanged and are covered by the
   suite. `port/solve` is not re-run as an oracle here; it is what the tests diff
   against.

   Rationale: hive plan [[20261128195557-2102d684]] step evidence-diagnosis.

   Runtime limits verified against Datahike 0.8.1910, pinned here because they
   are properties of the dependency, not of this namespace:
     - a collection `:find` (`[?e ...]`) is rejected when `:in` binds anything
       beyond `$`; tuple find is used throughout, which is what the port's
       set-of-tuples contract needs anyway;
     - `:in` must declare `$` before its own bindings;
     - keywords, UUIDs, longs, strings, booleans, sets, maps and VECTORS are all
       stored and returned natively under `:schema-flexibility :read`, so a
       portable fact is written as-is with no value encoding."
  (:require [clojure.string :as str]
            [datahike.api :as d]
            [hive-datahike.kg.store :as ks]
            [hive-spi.kg.protocol :as kg]
            [hive-test.evidence.port :as port]
            [taoensso.timbre :as log]))

;; SPDX-License-Identifier: MIT

(def internal-attributes
  "The store's own bookkeeping. Never part of the public fact view, and refused
   as a query's pattern attribute."
  #{:db/id :fact/pk :fact/key :fact/live})

(def public-view-strip
  "What `-facts-of` removes so the answer is exactly `port/stamp`'s output."
  [:db/id :fact/pk :fact/key :fact/live])

(def attribute-schema
  "`:read` flexibility infers value types from the first write, so only the
   attributes that need a NON-inferred property are declared here. `:fact/pk` is
   a plain string: see the ns docstring on why it must not be a unique identity."
  [{:db/ident       :fact/pk
    :db/valueType   :db.type/string
    :db/cardinality :db.cardinality/one}
   {:db/ident       :fact/key
    :db/valueType   :db.type/string
    :db/cardinality :db.cardinality/one}
   {:db/ident       :fact/live
    :db/valueType   :db.type/boolean
    :db/cardinality :db.cardinality/one}])

;; ── identity ───────────────────────────────────────────────────────────────

(defn logical-key
  "The portable slot a fact occupies, as the string demotion matches on. This is
   `port/fact-key` and nothing else: the adapter does not get to redefine what one
   fact is."
  [fact]
  (pr-str (port/fact-key fact)))

(defn- new-physical-key
  "A fresh row identity, one per SNAPSHOT (see the ns docstring: a stable one
   would resurrect stale attributes via upsert)."
  []
  (str (random-uuid)))

;; ── query translation ──────────────────────────────────────────────────────

(defn entity-variables
  "Every variable in a pattern's ENTITY position, in order, distinct. These are
   the positions Datalog projects as eids and `port/solve` binds to fact maps."
  [where]
  (into [] (distinct) (keep (fn [[e _ _]] (when (port/variable? e) e)) where)))

(defn- internal-attribute-problems
  "Problems with a query naming the store's bookkeeping as a pattern attribute,
   in the port's own `{:path :problem}` shape so an adapter refusal diagnoses
   exactly like a grammar refusal."
  [q]
  (into []
        (comp (map-indexed
               (fn [i p]
                 (when (and (vector? p) (= 3 (count p))
                            (contains? internal-attributes (nth p 1)))
                   {:path [:where i 1]
                    :problem (str (pr-str (nth p 1))
                                  " is internal store bookkeeping, not a fact "
                                  "attribute; the public view is :fact/run, "
                                  ":fact/kind and the fact's own :check/*, "
                                  ":evidence/* or :sensor/* keys")})))
              (remove nil?))
        (:where q)))

(defn check-query!
  "Refuse `q` unless the portable grammar accepts it AND it names only public
   attributes. The ex-info carries `:problems`, like the port's own gate."
  [q]
  (port/check-query! q)
  (when-let [ps (seq (internal-attribute-problems q))]
    (throw (ex-info (str "evidence query names internal store bookkeeping: "
                         (str/join "; " (map :problem ps)))
                    {:type ::internal-attribute :query q :problems ps})))
  q)

(defn translate
  "`q` as a Datahike query map over the live snapshot only.

   `:in` keeps `$` first (Datahike requires it), then the query's own bindings.
   `:find`/`:where` pass through unchanged apart from the appended `:fact/live`
   guards. Entity-position PROJECTION is fixed up after the query, not here."
  [q]
  (let [{:keys [find in where]} q
        guards (mapv (fn [v] [v :fact/live true]) (entity-variables where))]
    {:find  find
     :in    (into ['$] in)
     :where (into (vec where) guards)}))

(defn- public-fact
  "One entity as the portable fact map: the caller's attributes plus the store's
   `:fact/run`/`:fact/kind` stamp, minus bookkeeping."
  [db eid]
  (apply dissoc (into {} (d/entity db eid)) public-view-strip))

(defn- project
  "Rewrite entity-position find positions from eids to fact maps, on `db`.

   `port/solve` binds a variable in entity position to the whole fact map, so a
   raw Datalog projection (an eid) is a different answer to the same question."
  [db q rows]
  (let [{:keys [find where]} q
        ent? (into #{} (entity-variables where))
        idxs (into [] (comp (map-indexed (fn [i v] (when (ent? v) i)))
                            (remove nil?))
                   find)]
    (if (empty? idxs)
      rows
      (let [cache (volatile! {})
            fact  (fn [eid] (if-let [f (get @cache eid)]
                              f
                              (let [f (public-fact db eid)]
                                (vswap! cache assoc eid f)
                                f)))]
        (into #{}
              (map (fn [row]
                     (reduce (fn [r i] (assoc r i (fact (nth r i)))) row idxs)))
              rows)))))

;; ── the store ──────────────────────────────────────────────────────────────

(defn storage-key
  "The run-scoped storage identity of a fact: `[run-id (port/fact-key fact)]`.

   `port/fact-key` stays the PUBLIC identity and is global for checks, exactly as
   the portable contract declares. Storage is narrower: two runs that execute the
   same plan both keep their own snapshot of the same `:check/id`, because the
   run is what makes the row unique. Demotion therefore matches on this key, so a
   write for run B cannot retire run A's snapshot."
  [run-id fact]
  (pr-str [run-id (port/fact-key fact)]))

(defn- live-eids-for-keys
  "Live snapshot eids of THIS run whose storage key is in `keys`. Run-scoped on
   purpose: a second run storing the same check must not demote the first."
  [kg-store run-id keys]
  (if (empty? keys)
    []
    (->> (kg/query kg-store '{:find [?e ?k]
                              :in [$ ?r]
                              :where [[?e :fact/run ?r]
                                      [?e :fact/live true]
                                      [?e :fact/key ?k]]}
                    [run-id])
         (keep (fn [[eid k]] (when (some #{k} keys) eid)))
         vec)))

(defrecord DatahikeEvidenceStore [kg-store owned?]
  port/IEvidenceStore

  (-store-facts! [this run-id facts]
    (let [facts  (mapv #(port/stamp run-id %) facts)
          ;; Slots this write takes over: demote their live snapshots whichever
          ;; run held them, so the live view holds ONE snapshot per logical key
          ;; and `-facts-of` answers exactly what the memory oracle answers.
          demote (live-eids-for-keys kg-store run-id (mapv logical-key facts))
          txs    (into (mapv (fn [eid] [:db/retract eid :fact/live true]) demote)
                       (mapv (fn [f]
                               (assoc f
                                      :fact/pk   (new-physical-key)
                                      :fact/key  (logical-key f)
                                      :fact/live true))
                             facts))]
      ;; Retractions and inserts ride ONE transaction, so a reader never sees a
      ;; run with the fact missing.
      (when (seq txs) (kg/transact! kg-store txs))
      this))

  (-facts-of [_ run-id]
    (mapv (fn [[eid]] (public-fact (kg/db-snapshot kg-store) eid))
          (kg/query kg-store
                    '{:find [?e]
                      :in [$ ?r]
                      :where [[?e :fact/run ?r]
                              [?e :fact/live true]]}
                    [run-id])))

  (-query [_ q q-inputs]
    (check-query! q)
    ;; ONE snapshot for the join and for the entity-position rewrite, so a
    ;; concurrent write cannot make the projection disagree with the answer.
    (let [db   (kg/db-snapshot kg-store)
          dq   (translate q)
          rows (apply d/q dq db q-inputs)]
      (project db q rows)))

  (-clear-facts! [this]
    ;; LOGICAL clear: demote every live snapshot with one scalar retraction per
    ;; entity, so `-facts-of` is empty for every run afterwards -- the contract.
    ;; Physical rows are retained because a vector-valued entity cannot be
    ;; retracted on this Datahike (ns docstring); `purge!` reclaims the bytes.
    (let [live (kg/query kg-store '{:find [?e]
                                    :where [[?e :fact/live true]]})]
      (when (seq live)
        (kg/transact! kg-store (mapv (fn [[eid]] [:db/retract eid :fact/live true])
                                     live))))
    this))

;; ── construction ───────────────────────────────────────────────────────────

(defn- ensure-schema! [kg-store]
  (kg/transact! kg-store attribute-schema)
  kg-store)

(defn adapt
  "An IEvidenceStore over an EXISTING `hive-spi.kg.protocol/IKGStore`.

   The seam a host uses when it already has a Datahike store -- the live knowledge
   graph, a test fixture -- and wants run evidence in it without a second
   database. The store is NOT owned: `close!` will not shut it down and `purge!`
   refuses it."
  [kg-store]
  (ensure-schema! kg-store)
  (->DatahikeEvidenceStore kg-store false))

(defn create-store
  "A fresh, self-contained evidence store on its own Datahike database.

   Options are `hive-datahike.kg.store/create-store`'s (`:backend`, `:db-path`,
   `:store-name`, `:id`, `:keep-history?`, `:value-caps`, `:read-pool`), plus one
   change of default:

     :keep-history?  FALSE here, unlike the KG store. Run evidence is an
                     append-and-replace audit of what one run saw; full
                     bitemporality would retain every demoted snapshot twice over
                     for a store whose purpose is 'what is live now'.

   Returns the store, or nil when Datahike cannot be opened (inherited from
   `create-store`, which is rescue-wrapped)."
  [& [opts]]
  (when-let [kg-store (ks/create-store (merge {:keep-history? false} opts))]
    (ensure-schema! kg-store)
    (->DatahikeEvidenceStore kg-store true)))

(defn evidence-store? [x] (instance? DatahikeEvidenceStore x))

(defn close!
  "Release the adapter. Closes the underlying Datahike store ONLY when this
   adapter created it."
  [store]
  (when (and (evidence-store? store) (:owned? store))
    (kg/close! (:kg-store store)))
  nil)

(defn purgeable? [store]
  (boolean (and (evidence-store? store) (:owned? store))))

(defn purge!
  "DESTRUCTIVE: delete the evidence database and its bytes, reclaiming demoted
   snapshots. Requires `confirm = :i-mean-it`, matching the KG store's own
   destructive-call convention, and only valid for a store this adapter owns."
  [store confirm]
  (when-not (= confirm :i-mean-it)
    (throw (ex-info "purge! requires confirm=:i-mean-it"
                    {:passed-confirm confirm
                     :hint "This deletes the evidence database from disk."})))
  (when-not (purgeable? store)
    (throw (ex-info "purge! refuses a store the adapter does not own"
                    {:hint "Use the owner's own delete-database! path."})))
  (kg/delete-database! (:kg-store store) :i-mean-it)
  nil)

;; ── non-portable retention accessor ────────────────────────────────────────

(defn snapshots-of
  "Every PHYSICAL snapshot of one run's `fact-key`, live ones first.

   Explicitly NOT part of IEvidenceStore: the port answers 'what does this run
   have'. This is how a host inspects the rows after an in-run replacement -- an
   audit tool, not the diagnosis path."
  [store run-id fact-key]
  (when (evidence-store? store)
    (let [ks* (:kg-store store)
          db  (kg/db-snapshot ks*)]
      (->> (kg/query ks* '{:find [?e]
                           :in [$ ?r ?k]
                           :where [[?e :fact/run ?r]
                                   [?e :fact/key ?k]]}
                     [run-id (pr-str fact-key)])
           (map (fn [[eid]]
                  (let [m (into {} (d/entity db eid))]
                    (assoc (apply dissoc m public-view-strip)
                           :fact/live (boolean (:fact/live m))
                           :fact/run (:fact/run m)))))
           (sort-by (juxt (complement :fact/live) :fact/run))
           vec))))

(defn health
  "The adapter and the underlying KG store's health, so a host can tell 'the
   evidence store is broken' from 'no evidence was recorded'."
  [store]
  (if-not (evidence-store? store)
    {:status :unhealthy :backend :datahike-evidence
     :error {:message "not an evidence store"}}
    (assoc (ks/health (:kg-store store))
           :adapter :datahike-evidence
           :owned? (boolean (:owned? store)))))
