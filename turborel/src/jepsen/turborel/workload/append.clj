(ns jepsen.turborel.workload.append
  "Elle's list-append (jepsen.tests.cycle.append). Each key is a row of one
  of several tables, its list the comma-separated text of a CHARACTER VARYING
  column. An append is an UPDATE concatenating to the row, or an INSERT if the
  key has no row yet; a read is a SELECT by the key. A transaction of several
  such statements runs at SERIALIZABLE on the primary.

  The history is checked under each consistency model of
  :consistency-models, each in a directory elle-<model> of its own, so a
  run says where the guarantees break: strict serializability (what
  SERIALIZABLE on a primary that confirms its view should give),
  serializability, and snapshot isolation as a lower bound."
  (:require [clojure.string :as str]
            [clojure.tools.logging :refer [info]]
            [elle.list-append :as la]
            [jepsen [checker :as checker]
                    [client :as client]
                    [store :as store]]
            [jepsen.tests.cycle.append :as append]
            [jepsen.turborel.sql :as sql]))

(defn table
  [test k]
  (str "APPEND_" (mod k (:table-count test 2))))

(defn tables
  [test]
  (for [i (range (:table-count test 2))]
    (let [t (str "APPEND_" i)]
      [t (str "CREATE TABLE " t " (K INTEGER PRIMARY KEY, "
              "VAL CHARACTER VARYING(32767) NOT NULL)")])))

(defn parse-list
  [s]
  (when s
    (let [s (str/trim (str s))]
      (if (str/blank? s)
        []
        (mapv parse-long (str/split s #","))))))

(defn mop!
  [conn test [f k v :as mop]]
  (let [t (table test k)]
    (case f
      :r      [f k (parse-list (ffirst (sql/query conn (str "SELECT VAL FROM " t
                                                            " WHERE K = ?")
                                                  (int k))))]
      :append (let [n (sql/execute! conn (str "UPDATE " t " SET VAL = VAL || "
                                              "CAST(? AS CHARACTER VARYING(32)) "
                                              "WHERE K = ?")
                                    (str "," v) (int k))]
                (when (zero? n)
                  (sql/execute! conn (str "INSERT INTO " t " (K, VAL) VALUES (?, ?)")
                                (int k) (str v)))
                mop))))

(defrecord Client [conn]
  client/Client
  (open! [this test node]
    (assoc this :conn (sql/conn-state)))

  (setup! [this test]
    (sql/create-tables! test (tables test)))

  (invoke! [this test op]
    (let [txn    (:value op)
          wrote? (boolean (some (comp #{:append} first) txn))]
      (sql/with-txn [c conn test op wrote?]
        (mapv (partial mop! c test) txn))))

  (teardown! [this test])

  (close! [this test]
    (sql/drop-conn! conn)))

(defn model-checker
  "Elle's list-append checker under one consistency model, in a directory of
  its own."
  [opts model]
  (reify checker/Checker
    (check [this test history checker-opts]
      (la/check (assoc opts
                       :consistency-models [model]
                       :directory (.getCanonicalPath
                                    (store/path! test (:subdirectory checker-opts)
                                                 (str "elle-" (name model)))))
                history))))

(defn workload
  [opts]
  (let [models (:consistency-models opts [:strict-serializable
                                          :serializable
                                          :snapshot-isolation])
        eopts  {:key-count          (:key-count opts 10)
                :min-txn-length     (:min-txn-length opts 1)
                :max-txn-length     (:max-txn-length opts 4)
                :max-writes-per-key (:max-writes-per-key opts 32)}]
    (assoc (append/test eopts)
           :client  (Client. nil)
           :checker (checker/compose
                      (into {} (map (fn [m] [m (model-checker eopts m)])
                                    models))))))
