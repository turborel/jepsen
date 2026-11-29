(ns jepsen.turborel.workload.g2
  "Anti-dependency cycles through predicates (Adya's G2, jepsen.tests.adya).
  For each key two transactions run concurrently. Each reads both tables
  G2_A and G2_B by a predicate, WHERE K = ? AND MOD(V, 3) = 0, which no index
  answers, and inserts a row into its own table only if neither read found
  one. Under SERIALIZABLE at most one of the two may commit; both committing
  is G2 (write skew over a predicate), which the predicate reads must be
  certified against. At REPEATABLE READ and READ COMMITTED both may commit:
  the check is kept, but expected to break."
  (:require [jepsen [client :as client]
                    [independent :as independent]]
            [jepsen.tests.adya :as adya]
            [jepsen.turborel [isolation :as isolation]
                             [client :as tc]]))

(defn tables
  []
  (for [t ["G2_A" "G2_B"]]
    [t (str "CREATE TABLE " t " (ID INTEGER PRIMARY KEY, K INTEGER NOT NULL, V INTEGER NOT NULL)")]))

(defrecord Client [conn]
  client/Client
  (open! [this test node] (assoc this :conn (tc/conn-state node)))

  (setup! [this test] (tc/create-tables! test (tables)))

  (invoke! [this test op]
    (let [[k [a-id b-id]] (:value op)
          k (int k)]
      (tc/with-txn [c conn test op true]
        (let [seen (concat (tc/query c "SELECT ID FROM G2_A WHERE K = ? AND MOD(V, 3) = 0" k)
                           (tc/query c "SELECT ID FROM G2_B WHERE K = ? AND MOD(V, 3) = 0" k))]
          (when (seq seen)
            (tc/abort! {:seen (mapv first seen)}))
          (if a-id
            (tc/execute! c "INSERT INTO G2_A (ID, K, V) VALUES (?, ?, 30)" (int a-id) k)
            (tc/execute! c "INSERT INTO G2_B (ID, K, V) VALUES (?, ?, 30)" (int b-id) k))
          (:value op)))))

  (teardown! [this test])
  (close! [this test] (tc/drop-conn! conn)))

(defn workload
  [opts]
  {:client    (Client. nil)
   :generator (adya/g2-gen)
   :checker   (isolation/at-least
                (:isolation opts) [:serializable] (adya/g2-checker)
                "only SERIALIZABLE checks reads at commit; REPEATABLE READ and READ COMMITTED allow write skew over a predicate (G2)")})
