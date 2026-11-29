(ns jepsen.turborel.workload.statement-snapshot
  "One statement reads one snapshot, at every isolation level, READ COMMITTED
  included: there each statement takes a snapshot of its own (see
  doc/user/06-transactions.md).

  Rows of STMT_PAIRS come in pairs, keys 2p and 2p+1. A :write sets both rows
  of a pair to one fresh value, by two UPDATEs in one transaction. A read
  reads both rows of a pair by one statement: :read-in by WHERE K IN (?, ?),
  :read-join by a join of the table with itself. Each read must see the two
  rows equal, both written by one transaction or both by another: a pair
  seen torn is a statement that read two states."
  (:require [jepsen [checker :as checker]
                    [client :as client]
                    [generator :as gen]
                    [history :as h]
                    [random :as rand]]
            [jepsen.turborel.sql :as sql]))

(def table "STMT_PAIRS")

(def pair-count 5)

(defrecord Client [conn]
  client/Client
  (open! [this test node] (assoc this :conn (sql/conn-state node)))

  (setup! [this test]
    (sql/create-tables!
      test [[table (str "CREATE TABLE " table " (K INTEGER PRIMARY KEY, V BIGINT NOT NULL)")]])
    (sql/with-admin-conn
      test 180000
      (fn [c]
        (locking table
          (when (empty? (sql/query c (str "SELECT K FROM " table)))
            (doseq [k (range (* 2 pair-count))]
              (sql/execute! c (str "INSERT INTO " table " (K, V) VALUES (?, 0)") (int k))))))))

  (invoke! [this test op]
    (let [{:keys [pair v]} (:value op)
          a (int (* 2 pair))
          b (int (inc (* 2 pair)))]
      (case (:f op)
        :write     (sql/with-txn [c conn test op true]
                     (sql/execute! c (str "UPDATE " table " SET V = ? WHERE K = ?") (long v) a)
                     (sql/execute! c (str "UPDATE " table " SET V = ? WHERE K = ?") (long v) b)
                     (:value op))
        :read-in   (sql/with-txn [c conn test op false]
                     (let [m (into {} (map (fn [[k x]] [(long k) (long x)]))
                                   (sql/query c (str "SELECT K, V FROM " table " WHERE K IN (?, ?)") a b))]
                       (assoc (:value op) :seen [(get m (long a)) (get m (long b))])))
        :read-join (sql/with-txn [c conn test op false]
                     (let [[x y] (first (sql/query c (str "SELECT P.V, Q.V FROM " table " P, " table " Q"
                                                          " WHERE P.K = ? AND Q.K = ?")
                                                   a b))]
                       (assoc (:value op) :seen [(sql/->long x) (sql/->long y)]))))))

  (teardown! [this test])
  (close! [this test] (sql/drop-conn! conn)))

(defn generator
  []
  (let [next-v (atom 0)]
    (gen/mix [(fn [_ _] {:f :write, :value {:pair (rand/long pair-count), :v (swap! next-v inc)}})
              (fn [_ _] {:f :read-in, :value {:pair (rand/long pair-count)}})
              (fn [_ _] {:f :read-join, :value {:pair (rand/long pair-count)}})])))

(defn checker
  []
  (reify checker/Checker
    (check [_ test history _]
      (let [reads (filter #(and (#{:read-in :read-join} (:f %)) (= :ok (:type %)))
                          (h/client-ops history))
            torn  (remove (fn [op] (let [[x y] (:seen (:value op))] (and (some? x) (= x y))))
                          reads)]
        {:valid?     (empty? torn)
         :reads      (frequencies (map :f reads))
         :torn-count (count torn)
         :torn       (vec (take 16 torn))}))))

(defn workload
  [opts]
  {:client    (Client. nil)
   :generator (generator)
   :checker   (checker)})
