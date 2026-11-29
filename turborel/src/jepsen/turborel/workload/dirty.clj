(ns jepsen.turborel.workload.dirty
  "Aborted and intermediate reads, Adya's G1a and G1b, looked for directly.
  Rows of DIRTY are written three ways:

  - :abort-write writes a value, then rolls the transaction back on purpose;
  - :write2 writes a value, then another over it, and commits;
  - :read reads every row.

  No read may see a value an :abort-write wrote (G1a), nor the first value
  of a :write2 (G1b), nor the second of a :write2 that failed definitely.
  Every value written is unique."
  (:require [jepsen [checker :as checker]
                    [client :as client]
                    [generator :as gen]
                    [history :as h]
                    [random :as rand]]
            [jepsen.turborel.sql :as sql]))

(def table "DIRTY")

(def key-count 5)

(defn write!
  [c k v]
  (when (zero? (sql/execute! c (str "UPDATE " table " SET V = ? WHERE K = ?") (long v) (int k)))
    (sql/execute! c (str "INSERT INTO " table " (K, V) VALUES (?, ?)") (int k) (long v))))

(defrecord Client [conn]
  client/Client
  (open! [this test node] (assoc this :conn (sql/conn-state node)))

  (setup! [this test]
    (sql/create-tables!
      test [[table (str "CREATE TABLE " table " (K INTEGER PRIMARY KEY, V BIGINT NOT NULL)")]]))

  (invoke! [this test op]
    (let [{:keys [k v v2]} (:value op)]
      (case (:f op)
        :abort-write (sql/with-txn [c conn test op true]
                       (write! c k v)
                       (sql/abort! :rolled-back-on-purpose))
        :write2      (sql/with-txn [c conn test op true]
                       (write! c k v)
                       (write! c k v2)
                       (:value op))
        :read        (sql/with-txn [c conn test op false]
                       (into (sorted-map)
                             (map (fn [[k v]] [(long k) (long v)]))
                             (sql/query c (str "SELECT K, V FROM " table)))))))

  (teardown! [this test])
  (close! [this test] (sql/drop-conn! conn)))

(defn generator
  []
  (let [next-v (atom 0)]
    (gen/mix
      [(fn [_ _] {:f :abort-write
                  :value {:k (rand/long key-count), :v (swap! next-v inc)}})
       (fn [_ _] {:f :write2
                  :value {:k (rand/long key-count), :v (swap! next-v inc)
                          :v2 (swap! next-v inc)}})
       (gen/repeat {:f :read})
       (gen/repeat {:f :read})])))

(defn checker
  []
  (reify checker/Checker
    (check [_ test history _]
      (let [ops       (h/client-ops history)
            aborted   (set (keep #(when (and (= :abort-write (:f %)) (= :invoke (:type %)))
                                    (:v (:value %)))
                                 ops))
            middle    (set (keep #(when (and (= :write2 (:f %)) (= :invoke (:type %)))
                                    (:v (:value %)))
                                 ops))
            failed2   (set (keep #(when (and (= :write2 (:f %)) (= :fail (:type %)))
                                    (:v2 (:value %)))
                                 ops))
            reads     (filter #(and (= :read (:f %)) (= :ok (:type %))) ops)
            bad       (fn [vs]
                        (->> reads
                             (keep (fn [op]
                                     (let [seen (filter vs (vals (:value op)))]
                                       (when (seq seen) {:op op, :values (vec seen)}))))
                             (take 16)
                             vec))
            g1a       (bad aborted)
            g1b       (bad middle)
            g1a-fail  (bad failed2)]
        {:valid?          (and (empty? g1a) (empty? g1b) (empty? g1a-fail))
         :read-count      (count reads)
         :G1a             g1a
         :G1b             g1b
         :G1a-failed-write g1a-fail}))))

(defn workload
  [opts]
  {:client    (Client. nil)
   :generator (generator)
   :checker   (checker)})
