(ns jepsen.turborel.workload.long-fork
  "Long fork (jepsen.tests.long-fork): single-row inserts, and reads of
  groups of rows, which must agree on one order of the inserts, as snapshot
  isolation and anything stronger demand. Each key is a row of LONG_FORK,
  read by a statement of its own, so at READ COMMITTED a long fork is
  allowed: the check is kept, but expected to break."
  (:require [jepsen.client :as client]
            [jepsen.tests.long-fork :as lf]
            [jepsen.checker :as checker]
            [jepsen.turborel [isolation :as isolation]
                             [sql :as sql]]))

(def table "LONG_FORK")

(def group-size 3)

(defrecord Client [conn]
  client/Client
  (open! [this test node] (assoc this :conn (sql/conn-state node)))

  (setup! [this test]
    (sql/create-tables!
      test [[table (str "CREATE TABLE " table " (K INTEGER PRIMARY KEY, V INTEGER NOT NULL)")]]))

  (invoke! [this test op]
    (case (:f op)
      :write (sql/with-txn [c conn test op true]
               (doseq [[_ k v] (:value op)]
                 (sql/execute! c (str "INSERT INTO " table " (K, V) VALUES (?, ?)")
                               (int k) (int v)))
               (:value op))
      :read  (sql/with-txn [c conn test op false]
               (mapv (fn [[f k _]]
                       [f k (some-> (ffirst (sql/query c (str "SELECT V FROM " table
                                                              " WHERE K = ?")
                                                       (int k)))
                                    long)])
                     (:value op)))))

  (teardown! [this test])
  (close! [this test] (sql/drop-conn! conn)))

(defn workload
  [opts]
  (let [w (lf/workload group-size)]
    (assoc w
           :client  (Client. nil)
           :checker (isolation/at-least
                      (:isolation opts) [:repeatable-read :serializable] (:checker w)
                      "READ COMMITTED reads each row of a group in a snapshot of its own statement"))))
