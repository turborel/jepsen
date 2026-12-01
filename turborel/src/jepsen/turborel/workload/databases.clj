(ns jepsen.turborel.workload.databases
  "Several databases served by one process, each isolated from the others.

  Setup makes the databases of `names` by --database-create-sql. Each has
  accounts whose balances sum to a constant; clients transfer between and
  read the accounts of each, by a URL naming the database. Meanwhile some
  clients exhaust the last database's budget with a query sorting far more
  rows than its memory holds.

  Checked, for each database: every read sums to the constant; and for each
  database but the last, no operation fails for the last's exhausted budget
  (class 53), and operations succeed while it is being exhausted.

  Not yet: a database whose recovery fails as the process opens it, which
  needs a fault aimed at one database's files.

  The workload needs --databases-setting and the statement; without them, it
  is skipped."
  (:require [clojure.string :as str]
            [jepsen [checker :as checker]
                    [client :as client]
                    [generator :as gen]
                    [history :as h]
                    [random :as rand]]
            [jepsen.turborel [client :as tc]
                             [gate :as gate]])
  (:import (java.sql Connection)))

(def names ["JEPSEN_A" "JEPSEN_B"])
(def table "ACCTS")
(def accounts 5)
(def balance 100)
(def total (* accounts balance))

(def exhaust-query
  (str "WITH RECURSIVE R (N) AS (VALUES (1) UNION ALL SELECT N + 1 FROM R WHERE N < 50000000)"
       " SELECT N FROM R ORDER BY N DESC FETCH FIRST 1 ROWS ONLY"))

(defn create-sql
  [test database]
  (str/replace (:database-create-sql test) "{name}" database))

(defn- with-db-conn
  [test database f]
  (let [^Connection c (tc/open! test (tc/group-url test database))]
    (try (.setAutoCommit c true) (f c)
         (finally (tc/close! c)))))

(defrecord Client [conns g]
  client/Client
  (open! [this test node]
    (assoc this :conns (into {} (map (fn [d] [d (tc/conn-state node d)]) names))))

  (setup! [this test]
    (when-not (gate/ask! g test)
      (locking names
        (doseq [d names]
          (tc/with-admin-conn test 180000
            (fn [c] (try (tc/ddl! c (create-sql test d))
                         (catch java.sql.SQLException e
                           ; Made already, by another client or an earlier run.
                           (when-not (str/starts-with? (str (.getSQLState e)) "42")
                             (throw e))))))
          (with-db-conn test d
            (fn [c]
              (when-not (tc/table-exists? c table)
                (tc/ddl! c (str "CREATE TABLE " table " (ID INTEGER PRIMARY KEY, BALANCE BIGINT NOT NULL)"))
                (doseq [i (range accounts)]
                  (tc/execute! c (str "INSERT INTO " table " VALUES (?, ?)") (int i) (long balance))))))))))

  (invoke! [this test op]
    (or (gate/shut g op)
        (let [d (:database op)
              holder (get conns d)]
          (case (:f op)
            :transfer (let [{:keys [from to amount]} (:value op)]
                        (tc/with-txn [c holder test op true]
                          (tc/execute! c (str "UPDATE " table " SET BALANCE = BALANCE - ? WHERE ID = ?")
                                       (long amount) (int from))
                          (tc/execute! c (str "UPDATE " table " SET BALANCE = BALANCE + ? WHERE ID = ?")
                                       (long amount) (int to))
                          (:value op)))
            :read     (tc/with-txn [c holder test op false]
                        (into (sorted-map)
                              (map (fn [[i b]] [(long i) (long b)]))
                              (tc/query c (str "SELECT ID, BALANCE FROM " table))))
            :exhaust  (tc/with-txn [c holder test op false]
                        (tc/query c exhaust-query)
                        :done)))))

  (teardown! [this test])
  (close! [this test] (run! tc/drop-conn! (vals conns))))

(defn checker
  []
  (reify checker/Checker
    (check [_ test history _]
      (let [ops     (remove #(= :invoke (:type %)) (h/client-ops history))
            victim  (last names)
            ex      (filter #(= :exhaust (:f %)) ops)
            spans   (map (fn [op] [(:index (h/invocation history op)) (:index op)]) ex)
            during? (fn [op] (some (fn [[a b]] (< a (:index op) b)) spans))
            bad-sum (->> ops
                         (filter #(and (= :read (:f %)) (= :ok (:type %))
                                       (not= total (reduce + (vals (:value %))))))
                         (group-by :database))
            others  (filter #(not= victim (:database %)) ops)
            leaked  (filter #(some-> (:sqlstate (:error %)) (str/starts-with? "53")) others)
            served  (frequencies (map :database (filter #(and (= :ok (:type %)) (during? %))
                                                        others)))]
        {:valid?           (and (empty? bad-sum) (empty? leaked)
                                (every? #(pos? (get served % 0)) (butlast names)))
         :wrong-totals     (into {} (map (fn [[d rs]] [d (vec (take 4 rs))]) bad-sum))
         :exhausted        (frequencies (map #(or (:sqlstate (:error %)) (:type %)) ex))
         :others-refused-for-the-budget (vec (take 8 leaked))
         :others-served-while-exhausted served}))))

(defn workload
  [opts]
  (let [g (gate/gate {:settings   [(:databases-setting opts)]
                      :statements [(create-sql opts "JEPSEN_PROBE")]})]
    {:client          (Client. nil g)
     :generator       (fn [_ _]
                        (let [d (rand/nth names)
                              x (rand/double)]
                          (cond (< x 0.05) {:f :exhaust, :database (last names)}
                                (< x 0.6)  {:f :transfer, :database d
                                            :value {:from (rand/long accounts)
                                                    :to (rand/long accounts)
                                                    :amount (inc (rand/long 5))}}
                                :else      {:f :read, :database d})))
     :final-generator (gen/each-thread
                        (map (fn [d] (gen/until-ok (gen/repeat {:f :read, :database d}))) names))
     :checker         (gate/checker g (checker))}))
