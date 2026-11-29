(ns jepsen.turborel.workload.wr
  "Elle's rw-register (jepsen.tests.cycle.wr): transactions of writes and
  reads of registers, each a row of one of several tables. A write is an
  UPDATE, or an INSERT if the key has no row yet; a read a SELECT by the key.
  Every value written to a key is unique, so Elle infers the versions' order.
  Checked under the models of the test's isolation level, as append is."
  (:require [elle.rw-register :as rw]
            [jepsen [checker :as checker]
                    [client :as client]
                    [store :as store]]
            [jepsen.tests.cycle.wr :as wr]
            [jepsen.turborel.sql :as sql]
            [jepsen.turborel.workload.append :refer [final-reads models-checker]]))

(defn table
  [test k]
  (str "RW_" (mod k (:table-count test 2))))

(defn tables
  [test]
  (for [i (range (:table-count test 2))]
    (let [t (str "RW_" i)]
      [t (str "CREATE TABLE " t " (K INTEGER PRIMARY KEY, V BIGINT NOT NULL)")])))

(defn mop!
  [conn test [f k v :as mop]]
  (let [t (table test k)]
    (case f
      :r [f k (sql/->long (ffirst (sql/query conn (str "SELECT V FROM " t " WHERE K = ?")
                                             (int k))))]
      :w (do (when (zero? (sql/execute! conn (str "UPDATE " t " SET V = ? WHERE K = ?")
                                        (long v) (int k)))
               (sql/execute! conn (str "INSERT INTO " t " (K, V) VALUES (?, ?)")
                             (int k) (long v)))
             mop))))

(defrecord Client [conn]
  client/Client
  (open! [this test node] (assoc this :conn (sql/conn-state node)))
  (setup! [this test] (sql/create-tables! test (tables test)))
  (invoke! [this test op]
    (let [txn    (:value op)
          wrote? (boolean (some (comp #{:w} first) txn))]
      (sql/with-txn [c conn test op wrote?]
        (mapv (partial mop! c test) txn))))
  (teardown! [this test])
  (close! [this test] (sql/drop-conn! conn)))

(defn model-checker
  [opts model]
  (reify checker/Checker
    (check [this test history checker-opts]
      (rw/check (assoc opts
                       :consistency-models [model]
                       :directory (.getCanonicalPath
                                    (store/path! test (:subdirectory checker-opts)
                                                 (str "elle-" (name model)))))
                history))))

(defn workload
  [opts]
  (let [eopts  {:key-count          (:key-count opts 10)
                :min-txn-length     (:min-txn-length opts 1)
                :max-txn-length     (:max-txn-length opts 4)
                :max-writes-per-key (:max-writes-per-key opts 32)}]
    (assoc (wr/test eopts)
           :final-generator (final-reads)
           :client  (Client. nil)
           :checker (models-checker opts (partial model-checker eopts)))))
