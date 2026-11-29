(ns jepsen.turborel.workload.replica-reads
  "Reads on backups. A backup serves reads of what it holds, which may be
  behind, with one guarantee: a session whose REPLICATION.READ_AFTER names a commit's log position waits,
  before each statement, until its node has applied the log that far
  (doc/operator/09-replication.md, RULES.md D194). Past STATEMENT.TIMEOUT_MS
  the statement fails with SQLSTATE TBR01 and runs nothing.

  Each client owns a key of REPLICA_READS, which only it writes, each time a
  value one higher, on the primary, keeping the commit's position
  (TurborelConnection.commitPosition). It reads the key on its own node:

  - :read-after, with READ_AFTER set to the position of its last
    acknowledged write: it must read that write's value or a later one of its
    own, never an earlier one;
  - :read-stale, with no READ_AFTER: any value it wrote, but within one
    session on one node never lower than the session read before (the
    backup applies the log in order)."
  (:require [jepsen [checker :as checker]
                    [client :as client]
                    [generator :as gen]
                    [history :as h]]
            [jepsen.turborel.client :as tc])
  (:import (com.turborel.jdbc TurborelConnection)
           (java.sql Connection)))

(def table "REPLICA_READS")

(def next-key (atom 0))

(defn- backup-conn!
  "The client's connection to its own node, made if it has none."
  ^Connection [client test]
  (or @(:backup client)
      (let [c (tc/open! test (tc/node-url test (:node client)))]
        (.setAutoCommit c true)
        (tc/execute! c "SET STATEMENT.TIMEOUT_MS = 5000")
        (swap! (:session client) inc)
        (reset! (:backup client) c))))

(defn- read-backup!
  "Reads the client's key on its own node, after position if given."
  [client test op position]
  (try
    (let [c (backup-conn! client test)]
      (when position
        (tc/execute! c "SET REPLICATION.READ_AFTER = ?" (long position)))
      (let [r (try (tc/role c)
                   (catch Exception _ nil))
            v (tc/->long (ffirst (tc/query c (str "SELECT V FROM " table " WHERE K = ?")
                                             (int (:key client)))))]
        (when position
          (tc/execute! c "SET REPLICATION.READ_AFTER = 0"))
        (assoc op :type :ok
               :value (merge (:value op)
                             {:read v, :session @(:session client)
                              :role (:role r), :member (:member r)}))))
    (catch Exception e
      (tc/drop-conn! (:backup client))
      (assoc op :type :fail, :error (tc/error-of :body e)))))

(defrecord Client [node key conn backup session written]
  client/Client
  (open! [this test node]
    (assoc this
           :node    node
           :key     (swap! next-key inc)
           :conn    (tc/conn-state)
           :backup  (tc/conn-state)
           :session (atom 0)
           ; {:v the last value acknowledged, :position its commit's,
           ;  :attempted the highest value tried}
           :written (atom {:v nil, :position nil, :attempted 0})))

  (setup! [this test]
    (tc/create-tables!
      test [[table (str "CREATE TABLE " table " (K INTEGER PRIMARY KEY, V BIGINT NOT NULL)")]]))

  (invoke! [this test op]
    (case (:f op)
      :write
      (let [v   (inc (:attempted @written))
            _   (swap! written assoc :attempted v)
            k   (int key)
            op' (tc/with-txn [c conn test (assoc op :value {:key key, :v v}) true]
                  (when (zero? (tc/execute! c (str "UPDATE " table " SET V = ? WHERE K = ?")
                                             (long v) k))
                    (tc/execute! c (str "INSERT INTO " table " (K, V) VALUES (?, ?)") k (long v)))
                  (tc/result {:key key, :v v} {}))]
        (if (= :ok (:type op'))
          (let [pos (some-> @conn (.unwrap TurborelConnection) .commitPosition)]
            (swap! written assoc :v v :position pos)
            (assoc-in op' [:value :position] pos))
          op'))

      :read-after
      (let [{:keys [v position attempted]} @written]
        (if-not position
          (assoc op :type :fail, :error :no-position-yet)
          (read-backup! this test (assoc op :value {:key key, :expected v
                                                    :attempted attempted
                                                    :position position})
                        position)))

      :read-stale
      (let [{:keys [v attempted]} @written]
        (read-backup! this test (assoc op :value {:key key, :attempted attempted}) nil))))

  (teardown! [this test])

  (close! [this test]
    (tc/drop-conn! conn)
    (tc/drop-conn! backup)))

(defn checker
  []
  (reify checker/Checker
    (check [_ test history _]
      (let [oks    (filter #(= :ok (:type %)) (h/client-ops history))
            after  (filter #(= :read-after (:f %)) oks)
            stale  (filter #(= :read-stale (:f %)) oks)
            behind (->> after
                        (remove (fn [{{:keys [read expected attempted]} :value}]
                                  (and read (<= expected read attempted))))
                        (take 16)
                        vec)
            too-high (->> stale
                          (filter (fn [{{:keys [read attempted]} :value}]
                                    (and read (< attempted read))))
                          (take 16)
                          vec)
            backwards (->> (concat after stale)
                           (sort-by :index)
                           (group-by (fn [op] [(:process op) (:session (:value op))]))
                           (mapcat (fn [[_ ops]]
                                     (->> ops
                                          (partition 2 1)
                                          (keep (fn [[a b]]
                                                  (let [x (:read (:value a))
                                                        y (:read (:value b))]
                                                    (when (and x y (< y x))
                                                      {:before a, :after b})))))))
                           (take 16)
                           vec)
            writes (filter #(= :write (:f %)) oks)]
        {:valid?            (and (empty? behind) (empty? too-high) (empty? backwards))
         :writes            (count writes)
         :writes-with-position (count (filter #(:position (:value %)) writes))
         :read-after-count  (count after)
         :read-stale-count  (count stale)
         :read-after-on     (frequencies (map (comp :role :value) after))
         :read-after-behind behind
         :read-unwritten    too-high
         :read-backwards    backwards}))))

(defn workload
  [opts]
  {:client    (map->Client {})
   :generator (gen/each-thread
                (gen/cycle [{:f :write} {:f :read-after} {:f :read-stale}]))
   :checker   (checker)})
