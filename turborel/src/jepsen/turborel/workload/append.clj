(ns jepsen.turborel.workload.append
  "Elle's list-append (jepsen.tests.cycle.append). Each key is a row of one
  of several tables, its list the comma-separated text of a CHARACTER VARYING
  column. An append is an UPDATE concatenating to the row, or an INSERT if the
  key has no row yet; a read is a SELECT by the key. A transaction of several
  such statements runs on the primary, at the test's isolation level.

  The history is checked, each model in a directory elle-<model> of its own,
  under the models the test's isolation level guarantees: strict
  serializability at SERIALIZABLE, snapshot isolation at REPEATABLE READ,
  read committed at READ COMMITTED (jepsen.turborel.isolation). The stronger
  models are checked too, their failures kept but expected."
  (:require [clojure.string :as str]
            [clojure.tools.logging :refer [info]]
            [elle.list-append :as la]
            [jepsen [checker :as checker]
                    [client :as client]
                    [generator :as gen]
                    [store :as store]]
            [jepsen.tests.cycle.append :as append]
            [jepsen.turborel [isolation :as isolation]
                             [sql :as sql]]))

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
    (assoc this :conn (sql/conn-state node)))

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

(defrecord FinalReads [f]
  gen/Generator
  (op [this test ctx]
    (when-let [mk (:max-key ctx)]
      (gen/op (->> (range (inc mk))
                   (partition-all 8)
                   (map (fn [ks]
                          (gen/until-ok
                            (gen/repeat {:f :txn, :value (mapv (fn [k] [f k nil]) ks)})))))
              test ctx)))
  (update [this test ctx event] this))

(defn final-reads
  "Reads every key ever written, eight a transaction, each transaction tried
  again until it succeeds, so a node still recovering costs no key its final
  read. f is the read's function: :r."
  []
  (FinalReads. :r))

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


(defn models-checker
  "Elle's checks under the models the test's isolation level must satisfy,
  or those --consistency-models names; and, kept but expected to break, the
  stronger ones the level does not promise. model-checker makes one."
  [opts model-checker]
  (let [{:keys [required informational]}
        (if-let [ms (seq (:consistency-models opts))]
          {:required ms, :informational {}}
          (isolation/elle-models (:isolation opts :serializable)))]
    (checker/compose
      (merge (into {} (map (fn [m] [m (model-checker m)]) required))
             (into {} (map (fn [[m why]] [m (isolation/expected (model-checker m) why)])
                           informational))))))

(defn workload
  [opts]
  (let [eopts  {:key-count          (:key-count opts 10)
                :min-txn-length     (:min-txn-length opts 1)
                :max-txn-length     (:max-txn-length opts 4)
                :max-writes-per-key (:max-writes-per-key opts 32)}]
    (assoc (append/test eopts)
           :final-generator (final-reads)
           :client  (Client. nil)
           :checker (models-checker opts (partial model-checker eopts)))))
