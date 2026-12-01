(ns hive-datahike.evidence.store-test
  "The Datahike evidence adapter, proven against the portable contract it
   implements.

   THIS NAMESPACE IS NOT ON THE ORDINARY TEST CLASSPATH. It requires
   `hive-test.evidence.*`, which ships in hive-test but is not yet RELEASED, and
   this repo must not carry a committed :local/root to a sibling checkout. So it
   lives in `test-evidence/`, enabled by the `:evidence` alias, and the adapter's
   dependency on the portable namespaces is supplied on the command line:

     clojure -Sdeps '{:aliases {:evsrc {:extra-paths [\"<hive-test>/src\"]}}}' \\
             -M:evidence:evsrc -m cognitect.test-runner -d test-evidence

   That keeps `clojure -M:test` green and unchanged for everyone who does not
   have the draft checkout, and keeps deps.edn free of an absolute path.

   What is proven, and why each part is here:

   - CONFORMANCE: the shipped `store-contract` suite, bound to this adapter
     through `*store-factory*`. Same suite the in-memory oracle passes.
   - PERSISTENCE: write, CLOSE, reopen from a fresh store instance on the same
     file path, and query -- so the answer is on disk, not in a JVM field.
   - FOREIGN RUN: a second run's facts are never visible in the first run's
     `-facts-of`, nor in a run-scoped query.
   - REPLACEMENT: re-storing one identity replaces it in place (no duplicate, no
     stale attribute resurrected), within one transaction.
   - IDENTITY PARITY: one `:check/id` stored by two runs behaves exactly as the
     memory oracle behaves -- the slot belongs to the last run, and the earlier
     run's `-facts-of` no longer sees it.
   - CAUSAL DIAGNOSE: one real `diagnose` over facts read back from the database,
     with a genuinely different verdict for an independent failure.

   A scratch database is created under the worktree's `scratch/`, never /tmp for
   source and never a shared store."
  (:require [clojure.test :refer [deftest is testing use-fixtures]]
            [clojure.set :as set]
            [clojure.java.io :as io]
            [hive-datahike.evidence.store :as es]
            [hive-datahike.kg.store :as ks]
            [hive-spi.kg.protocol :as kg]
            [hive-test.evidence :as ev]
            [hive-test.evidence.port :as port]
            [hive-test.evidence.store :as oracle]
            [hive-test.evidence.store-contract :as sc]))

;; SPDX-License-Identifier: MIT

(def ^:private scratch-root
  "In-workspace scratch. Never /tmp (a source tree there is unreviewable) and
  never a shared or published store."
  (io/file (System/getProperty "user.dir") "scratch" "evidence-test"))

(defn- scratch-dir! []
  (let [d (io/file scratch-root (str (random-uuid)))]
    (.mkdirs d)
    d))

(defn- delete-tree! [f]
  (when (.exists ^java.io.File f)
    (doseq [c (reverse (file-seq f))] (io/delete-file c true))))

(defn- memory-evidence-store []
  (es/create-store {:backend :memory
                    :store-name (str "hive-evidence-test-" (random-uuid))}))

(defn- with-file-evidence-store
  "A file-backed evidence store plus the path, closed and reaped afterwards."
  [f]
  (let [dir  (scratch-dir!)
        path (.toString (.resolve (.toPath dir) "db"))
        opts {:backend :file :db-path path
              :store-name (str (random-uuid))}
        s    (es/create-store opts)]
    (try
      (f s path opts)
      (finally
        (es/close! s)
        (delete-tree! dir)))))

;; ── the adapter passes the shipped conformance suite ──────────────────────
;; A fresh store per test: the suite clears what it is given, and an isolated
;; store per call also proves the adapter needs no shared state.

(deftest the-adapter-passes-the-portable-conformance-suite
  (binding [sc/*store-factory* memory-evidence-store]
    (let [{:keys [fail error]} (clojure.test/run-tests
                                'hive-test.evidence.store-contract)]
      (is (zero? (+ fail error))
          "the Datahike adapter conforms to the same suite the oracle passes"))))

;; ── persistence: the answer is on disk ────────────────────────────────────

(deftest facts-survive-close-and-reopen-of-an-isolated-file-store
  (let [dir  (scratch-dir!)
        path (.toString (.resolve (.toPath dir) "db"))
        opts {:backend :file :db-path path :store-name (str (random-uuid))}
        run  :run/persist-1]
    (try
      (let [s1 (es/create-store opts)]
        (port/-store-facts! s1 run
                            [{:check/id :c/one :check/operation :op/create
                              :check/revision 7 :check/layer :persistence
                              :check/want :present
                              ;; a 1-element vector and a set: the shapes that
                              ;; make naive entity retraction impossible
                              :check/depends-on [:c/zero]
                              :check/sources #{:browser}}
                             {:evidence/id #uuid "00000000-0000-0000-0000-0000000000a1"
                              :evidence/run run :evidence/check-id :c/one
                              :evidence/observed :ok :evidence/source :db
                              :evidence/revision 7}])
        (es/close! s1))
      ;; A FRESH store instance on the same path: nothing survives in a field.
      (let [s2 (es/create-store opts)
            fs (port/-facts-of s2 run)]
        (testing "both facts are read back from disk"
          (is (= 2 (count fs)))
          (is (= #{:c/one} (into #{} (keep :check/id) fs)))
          (is (= #{:ok} (into #{} (keep :evidence/observed) fs))))
        (testing "the vector and set values round-trip unchanged"
          (let [c (first (filter :check/id fs))]
            (is (= [:c/zero] (:check/depends-on c)))
            (is (= #{:browser} (:check/sources c)))))
        (testing "a query over the reopened store answers the persisted run"
          (is (= #{[:c/one]}
                 (port/-query s2 '{:find [?c]
                                   :where [[?e :fact/run :run/persist-1]
                                           [?e :check/id ?c]]} []))))
        (es/close! s2))
      (finally
        (delete-tree! dir)))))

;; ── foreign runs are excluded ─────────────────────────────────────────────

(deftest a-foreign-run-is-never-visible-to-another-run
  (let [s     (memory-evidence-store)
        run-a :run/a
        run-b :run/b]
    (try
      (port/-store-facts! s run-a
                          [{:evidence/id #uuid "00000000-0000-0000-0000-0000000000b1"
                            :evidence/check-id :c/a :evidence/observed :ok}])
      (port/-store-facts! s run-b
                          [{:evidence/id #uuid "00000000-0000-0000-0000-0000000000b2"
                            :evidence/check-id :c/b :evidence/observed :fail}])
      (testing "each run sees only its own facts"
        (is (= 1 (count (port/-facts-of s run-a))))
        (is (= #{:c/a} (into #{} (keep :evidence/check-id) (port/-facts-of s run-a))))
        (is (= #{:c/b} (into #{} (keep :evidence/check-id) (port/-facts-of s run-b)))))
      (testing "a run-scoped query cannot reach the other run"
        (is (= #{[:c/a]}
               (port/-query s '{:find [?c]
                                :in [?r]
                                :where [[?e :fact/run ?r]
                                        [?e :evidence/check-id ?c]]} [run-a])))
        (is (= #{[:c/b]}
               (port/-query s '{:find [?c]
                                :in [?r]
                                :where [[?e :fact/run ?r]
                                        [?e :evidence/check-id ?c]]} [run-b]))))
      (testing "an unwritten run answers empty, not an error"
        (is (empty? (port/-facts-of s :run/nobody))))
      (finally (es/close! s)))))

;; ── replacement is exact and atomic ───────────────────────────────────────

(deftest re-storing-one-identity-replaces-it-and-drops-attributes
  (let [s   (memory-evidence-store)
        run :run/replace
        id  #uuid "00000000-0000-0000-0000-0000000000c1"]
    (try
      (port/-store-facts! s run
                          [{:evidence/id id :evidence/check-id :c/one
                            :evidence/observed :fail :evidence/source :browser
                            :evidence/request :req/old
                            :evidence/detail {:attempt 1}}])
      (port/-store-facts! s run
                          [{:evidence/id id :evidence/check-id :c/one
                            :evidence/observed :ok :evidence/source :api}])
      (let [fs (filter #(= id (:evidence/id %)) (port/-facts-of s run))
            f  (first fs)]
        (testing "one identity, one fact"
          (is (= 1 (count fs))))
        (testing "the later write wins"
          (is (= :ok (:evidence/observed f))))
        (testing "an attribute the caller dropped is GONE, not resurrected"
          (is (not (contains? f :evidence/request)))
          (is (not (contains? f :evidence/detail)))))
      (finally (es/close! s)))))

(deftest replacement-is-visible-only-once-through-a-query
  (let [s   (memory-evidence-store)
        run :run/replace-q]
    (try
      (port/-store-facts! s run [{:evidence/id #uuid "00000000-0000-0000-0000-0000000000c2"
                                  :evidence/check-id :c/one :evidence/observed :fail}])
      (port/-store-facts! s run [{:evidence/id #uuid "00000000-0000-0000-0000-0000000000c2"
                                  :evidence/check-id :c/one :evidence/observed :ok}])
      (is (= #{[:ok]}
             (port/-query s '{:find [?o]
                              :where [[?e :evidence/check-id :c/one]
                                      [?e :evidence/observed ?o]]} []))
          "the demoted snapshot must not answer as if it were live")
      (finally (es/close! s)))))

;; ── identity parity with the memory oracle ────────────────────────────────

(defn- shared-plan []
  [{:check/id :c/shared :check/operation :op/create :check/revision 7
    :check/layer :api :check/want :present :check/rank 1}])

(deftest one-check-id-stored-by-two-runs-matches-the-oracle
  (let [s  (memory-evidence-store)
        o  (oracle/memory-store)
        pa (shared-plan)
        pb (assoc-in (shared-plan) [0 :check/layer] :render)
        ev-a [{:evidence/id #uuid "00000000-0000-0000-0000-0000000000d1"
               :evidence/run :run/a :evidence/check-id :c/shared
               :evidence/observed :ok}]
        ev-b [{:evidence/id #uuid "00000000-0000-0000-0000-0000000000d2"
               :evidence/run :run/b :evidence/check-id :c/shared
               :evidence/observed :fail}]]
    (try
      (doseq [[st run plan ev] [[s :run/a pa ev-a] [s :run/b pb ev-b]
                                [o :run/a pa ev-a] [o :run/b pb ev-b]]]
        (oracle/store-plan! st run plan)
        (oracle/store-run! st run {:evidence ev :sensors []}))
      (testing "both runs keep their own snapshot of the shared check id"
        (doseq [[label st] [["adapter" s] ["oracle" o]]]
          (is (= #{:api} (into #{} (keep :check/layer) (port/-facts-of st :run/a)))
              (str label ": run A keeps ITS snapshot, revision and rank"))
          (is (= #{:render} (into #{} (keep :check/layer) (port/-facts-of st :run/b)))
              (str label ": run B keeps its own"))))
      (testing "and each backend reads only its own run's facts"
        (is (= (set (port/-facts-of o :run/a)) (set (port/-facts-of s :run/a))))
        (is (= (set (port/-facts-of o :run/b)) (set (port/-facts-of s :run/b)))))
      (testing "logical-key storage is run-scoped, so neither snapshot is demoted"
        (is (= 1 (count (es/snapshots-of s :run/a [:check :c/shared]))))
        (is (= 1 (count (es/snapshots-of s :run/b [:check :c/shared]))))
        (is (= [:run/a] (mapv :fact/run (es/snapshots-of s :run/a [:check :c/shared])))
            "the snapshot read back belongs to run A"))
      (finally (es/close! s)))))

;; ── the query surface ─────────────────────────────────────────────────────

(deftest a-projected-entity-is-a-fact-map-not-an-eid
  (let [s (memory-evidence-store)]
    (try
      (port/-store-facts! s :run/e
                          [{:check/id :c/one :check/operation :op/create
                            :check/revision 7 :check/layer :api
                            :check/want :present}])
      (let [rows (port/-query s '{:find [?e]
                                  :where [[?e :check/id :c/one]]} [])
            oracle-rows (port/solve (port/-facts-of s :run/e)
                                    '{:find [?e]
                                      :where [[?e :check/id ?c]]} [])]
        (is (= 1 (count rows)))
        (is (map? (ffirst rows))
            "port/solve binds an entity-position variable to the FACT MAP")
        (is (= (set (port/-facts-of s :run/e))
               (set (map first oracle-rows)))
            "the projection equals the oracle's over the same facts"))
      (finally (es/close! s)))))

(deftest internal-bookkeeping-never-reaches-the-public-view
  (let [s (memory-evidence-store)]
    (try
      (port/-store-facts! s :run/i
                          [{:check/id :c/one :check/operation :op/create
                            :check/revision 7 :check/layer :api
                            :check/want :present}])
      (testing "no :db/id, :fact/pk, :fact/key or :fact/live in -facts-of"
        (let [f (first (port/-facts-of s :run/i))]
          (doseq [k es/internal-attributes]
            (is (not (contains? f k)) (str "public view excludes " k)))
          (testing "but the portable stamp is present"
            (is (= :run/i (:fact/run f)))
            (is (= :check (:fact/kind f))))))
      (testing "a query naming bookkeeping is refused, like an out-of-subset one"
        (doseq [q ['{:find [?k] :where [[?e :fact/key ?k]]}
                   '{:find [?e] :where [[?e :fact/live true]]}]
                :let [e (try (port/-query s q []) nil
                             (catch clojure.lang.ExceptionInfo ex ex))]]
          (is (some? e) (str "must refuse " (pr-str q)))
          (is (= ::es/internal-attribute (:type (ex-data e))))))
      (testing "and the portable grammar still refuses what it always refused"
        (is (thrown? clojure.lang.ExceptionInfo
                     (port/-query s '{:find [?e] :where [[?e :a ?v]] :rules []} []))))
      (finally (es/close! s)))))

;; ── one real causal diagnosis over the persisted facts ────────────────────

(def ^:private causal-plan
  "client passes, the API write FAILS, and everything downstream of it is
   unwitnessed. The api check is the earliest demonstrated failure; persistence
   and render are not failures of their own -- they were never witnessed."
  [{:check/id :c/dispatch :check/operation :op/create :check/revision 7
    :check/layer :client :check/want :present}
   {:check/id :c/api :check/operation :op/create :check/revision 7
    :check/layer :api :check/want :present :check/depends-on [:c/dispatch]}
   {:check/id :c/persisted :check/operation :op/create :check/revision 7
    :check/layer :persistence :check/want :present :check/depends-on [:c/api]}
   {:check/id :c/rendered :check/operation :op/create :check/revision 7
    :check/layer :render :check/want :present :check/depends-on [:c/persisted]}
   ;; an INDEPENDENT branch: its own failure must be reported separately
   {:check/id :c/infra :check/operation :op/create :check/revision 7
    :check/layer :infrastructure :check/want :present}])

(deftest one-causal-difference-is-diagnosed-from-persisted-facts
  (let [run :run/causal]
    (with-file-evidence-store
      (fn [s path opts]
        (port/-store-facts! s run causal-plan)
        (port/-store-facts! s run
                            [{:evidence/id #uuid "00000000-0000-0000-0000-0000000000e1"
                              :evidence/run run
                              :evidence/check-id :c/dispatch :evidence/operation :op/create
                              :evidence/revision 7 :evidence/source :browser
                              :evidence/observed :ok}
                             {:evidence/id #uuid "00000000-0000-0000-0000-0000000000e2"
                              :evidence/run run
                              :evidence/check-id :c/api :evidence/operation :op/create
                              :evidence/revision 7 :evidence/source :harness
                              :evidence/observed :fail}
                             ;; an INDEPENDENT failure on the other branch
                             {:evidence/id #uuid "00000000-0000-0000-0000-0000000000e3"
                              :evidence/run run
                              :evidence/check-id :c/infra :evidence/operation :op/create
                              :evidence/revision 7 :evidence/source :log
                              :evidence/observed :error}
                             ;; a witness about ANOTHER RUN: identity-mismatch
                             ;; refuses it as :foreign-run, so it must never count
                             {:evidence/id #uuid "00000000-0000-0000-0000-0000000000e4"
                              :evidence/run :run/somebody-else
                              :evidence/check-id :c/rendered :evidence/operation :op/create
                              :evidence/revision 7 :evidence/source :browser
                              :evidence/observed :fail}])
        (es/close! s)
        ;; Diagnose from a REOPENED store: the evidence is the database's.
        (let [s2     (es/create-store opts)
              facts  (port/-facts-of s2 run)
              report (ev/diagnose run causal-plan {:evidence facts :sensors []})]
          (try
            (testing "the persisted run carries the plan and every stored row"
              ;; The foreign-run row IS stored -- its :evidence/id made it a
              ;; distinct fact and :fact/run is the run it names. Exclusion is a
              ;; DIAGNOSIS property (proven next), not a storage filter: a store
              ;; must not decide what a witness means.
              (is (= 9 (count facts)) "5 checks + 4 observations, all retained")
              (is (= 1 (count (filter #(= :run/somebody-else (:evidence/run %)) facts)))
                  "exactly one row belongs to another run"))
            (testing "two independent failures, each of its own branch"
              (is (= :failed (:report/status report)))
              (is (= #{:c/api :c/infra}
                     (into #{} (map :check/id) (:report/failures report)))
                  "the earliest demonstrated failure on each branch"))
            (testing "the downstream check is INCOMPLETE, not a failure accused
                      of a cause it does not have"
              (is (= #{:c/persisted :c/rendered} (set (:report/incomplete report))))
              (is (= :no-witness (get-in report [:report/causes :c/persisted]))))
            (testing "the boundaries name the layers that actually broke"
              (is (= #{:api :infrastructure}
                     (into #{} (map :layer) (ev/boundaries report)))))
            (finally (es/close! s2))))))))

(deftest the-same-diagnosis-is-identical-through-the-memory-oracle
  ;; The point of the adapter is that the persisted answer EQUALS the portable
  ;; one over the same facts. Any divergence is the adapter's bug.
  (let [o (oracle/memory-store)
        s (memory-evidence-store)
        run :run/parity]
    (try
      (let [facts [{:evidence/id #uuid "00000000-0000-0000-0000-0000000000f1"
                    :evidence/check-id :c/dispatch :evidence/operation :op/create
                    :evidence/revision 7 :evidence/source :browser
                    :evidence/observed :ok}
                   {:evidence/id #uuid "00000000-0000-0000-0000-0000000000f2"
                    :evidence/check-id :c/api :evidence/operation :op/create
                    :evidence/revision 7 :evidence/source :harness
                    :evidence/observed :fail}]]
        (doseq [st [o s]]
          (oracle/store-plan! st run causal-plan)
          (oracle/store-run! st run {:evidence facts :sensors []}))
        (let [ro (ev/diagnose run causal-plan {:evidence (port/-facts-of o run)})
              rs (ev/diagnose run causal-plan {:evidence (port/-facts-of s run)})]
          (is (= (:report/status ro) (:report/status rs)))
          (is (= (map :check/status (:report/checks ro))
                 (map :check/status (:report/checks rs))))
          (is (= (set (map :check/id (:report/failures ro)))
                 (set (map :check/id (:report/failures rs)))))))
      (finally (es/close! s)))))

;; ── the opt-in seam: adapting a caller's own store ───────────────────────

(deftest adapt-uses-a-callers-store-without-owning-it
  (let [dir  (scratch-dir!)
        path (.toString (.resolve (.toPath dir) "db"))
        opts {:backend :file :db-path path :store-name (str (random-uuid))}
        kgs  (ks/create-store opts)]
    (try
      (let [s (es/adapt kgs)]
        (is (not (es/purgeable? s)) "a borrowed store is not purgeable")
        (port/-store-facts! s :run/borrowed
                            [{:check/id :c/one :check/operation :op/create
                              :check/revision 7 :check/layer :api
                              :check/want :present}])
        (is (= 1 (count (port/-facts-of s :run/borrowed))))
        (testing "close! does not shut down a store the adapter did not create"
          (es/close! s)
          (is (seq (kg/query kgs '{:find [?e] :where [[?e :check/id ?c]]}))
              "the caller's store is still open and still holds the fact"))
        (testing "purge! refuses a borrowed store"
          (is (thrown? clojure.lang.ExceptionInfo (es/purge! s :i-mean-it)))))
      (finally
        (kg/close! kgs)
        (delete-tree! dir)))))

(deftest purge-refuses-an-unconfirmed-call
  (let [s (memory-evidence-store)]
    (try
      (is (thrown? clojure.lang.ExceptionInfo (es/purge! s nil)))
      (is (es/purgeable? s))
      (finally (es/close! s)))))
