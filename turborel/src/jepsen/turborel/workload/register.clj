(ns jepsen.turborel.workload.register
  "Single-key registers, read, written and compare-and-set, each a row of
  REGISTER, checked linearizable by Knossos key by key
  (jepsen.tests.linearizable-register, on independent keys). Each operation
  is a transaction of its own on the primary; a compare-and-set is an UPDATE
  ... WHERE V = the expected value, which fails, definitely, if it changes no
  row. The concurrency must be a multiple of twice the nodes."
  (:require [jepsen [client :as client]
                    [independent :as independent]]
            [jepsen.tests.linearizable-register :as lr]
            [jepsen.turborel.sql :as sql]))

(def table "REGISTER")

(defrecord Client [conn]
  client/Client
  (open! [this test node] (assoc this :conn (sql/conn-state node)))

  (setup! [this test]
    (sql/create-tables!
      test [[table (str "CREATE TABLE " table " (K INTEGER PRIMARY KEY, V INTEGER)")]]))

  (invoke! [this test op]
    (let [[k v] (:value op)
          k     (int k)]
      (case (:f op)
        :read
        (sql/with-txn [c conn test op false]
          (independent/tuple
            k (some-> (ffirst (sql/query c (str "SELECT V FROM " table " WHERE K = ?") k))
                      long)))

        :write
        (sql/with-txn [c conn test op true]
          (when (zero? (sql/execute! c (str "UPDATE " table " SET V = ? WHERE K = ?")
                                     (int v) k))
            (sql/execute! c (str "INSERT INTO " table " (K, V) VALUES (?, ?)") k (int v)))
          (:value op))

        :cas
        (let [[old new] v]
          (sql/with-txn [c conn test op true]
            (when (zero? (sql/execute! c (str "UPDATE " table " SET V = ? WHERE K = ? AND V = ?")
                                       (int new) k (int old)))
              (sql/abort! :precondition))
            (:value op))))))

  (teardown! [this test])
  (close! [this test] (sql/drop-conn! conn)))

(defn workload
  [opts]
  (assoc (lr/test {:nodes (:nodes opts), :per-key-limit 100})
         :client (Client. nil)))
