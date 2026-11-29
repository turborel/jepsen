(ns jepsen.turborel.workload.internal
  "Internal consistency: a transaction reads its own writes. Each :txn
  writes a key a fresh value, reads it by the key, adds one to it by UPDATE
  ... SET V = V + 1, reads it again, and counts the rows a predicate on the
  new value finds. Every acknowledged transaction must have read the value it
  wrote, then that value plus one, and counted one row; any other result is
  an internal anomaly."
  (:require [jepsen [checker :as checker]
                    [client :as client]
                    [generator :as gen]
                    [history :as h]
                    [random :as rand]]
            [jepsen.turborel.sql :as sql]))

(def table "INTERNAL")

(def key-count 8)

(defrecord Client [conn]
  client/Client
  (open! [this test node] (assoc this :conn (sql/conn-state node)))

  (setup! [this test]
    (sql/create-tables!
      test [[table (str "CREATE TABLE " table " (K INTEGER PRIMARY KEY, V BIGINT NOT NULL)")]]))

  (invoke! [this test op]
    (let [{:keys [k v]} (:value op)
          k (int k)]
      (sql/with-txn [c conn test op true]
        (when (zero? (sql/execute! c (str "UPDATE " table " SET V = ? WHERE K = ?") (long v) k))
          (sql/execute! c (str "INSERT INTO " table " (K, V) VALUES (?, ?)") k (long v)))
        (let [r1 (sql/->long (ffirst (sql/query c (str "SELECT V FROM " table " WHERE K = ?") k)))
              _  (sql/execute! c (str "UPDATE " table " SET V = V + 1 WHERE K = ?") k)
              r2 (sql/->long (ffirst (sql/query c (str "SELECT V FROM " table " WHERE K = ?") k)))
              n  (sql/->long (ffirst (sql/query c (str "SELECT COUNT(*) FROM " table
                                                       " WHERE V = ? AND K = ?")
                                                (long (inc v)) k)))]
          (assoc (:value op) :read r1, :read-after-add r2, :count n)))))

  (teardown! [this test])
  (close! [this test] (sql/drop-conn! conn)))

(defn checker
  []
  (reify checker/Checker
    (check [_ test history _]
      (let [oks  (filter #(and (= :ok (:type %)) (= :txn (:f %))) (h/client-ops history))
            bad  (->> oks
                      (remove (fn [{{:keys [v read read-after-add count]} :value}]
                                (and (= v read) (= (inc v) read-after-add) (= 1 count))))
                      (take 16)
                      vec)]
        {:valid?   (empty? bad)
         :ok-count (clojure.core/count oks)
         :errors   bad}))))

(defn workload
  [opts]
  (let [next-v (atom 0)]
    {:client    (Client. nil)
     :generator (fn [_ _] {:f :txn, :value {:k (rand/long key-count)
                                            :v (* 10 (swap! next-v inc))}})
     :checker   (checker)}))
