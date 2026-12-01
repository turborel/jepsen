(ns jepsen.turborel.workload.spread
  "Large reads whose parallel parts run on several members of the group.

  SPREAD holds rows in groups, their values summing to a constant that
  transfers between rows keep. A read sets the setting that spreads a
  query's parts (--spread-setting, to --spread-members members), and in one
  SERIALIZABLE transaction, so one snapshot, reads each group's count and sum
  spread, then the same with the setting at 0, run on one node. The two must
  give the same rows, and the sums must add up to the constant, whichever
  members ran which parts and whatever faults took members away meanwhile.
  EXPLAIN of the query is kept, to show where its parts ran, and the reads
  that succeeded while a member was killed or paused are counted: their
  lost parts ran again elsewhere.

  The workload needs the setting; without it, it is skipped."
  (:require [clojure.string :as str]
            [jepsen [checker :as checker]
                    [client :as client]
                    [generator :as gen]
                    [history :as h]
                    [random :as rand]]
            [jepsen.turborel [client :as tc]
                             [gate :as gate]]))

(def table "SPREAD")
(def row-count 20000)
(def group-count 50)
(def initial 100)

(def query
  (str "SELECT GRP, COUNT(*), SUM(V) FROM " table " GROUP BY GRP ORDER BY GRP"))

(defn- grouped
  [rows]
  (mapv (fn [[g n s]] [(long g) (long n) (long s)]) rows))

(defrecord Client [conn g]
  client/Client
  (open! [this test node] (assoc this :conn (tc/conn-state node)))

  (setup! [this test]
    (when-not (gate/ask! g test)
      (tc/create-tables!
        test [[table (str "CREATE TABLE " table " (ID INTEGER PRIMARY KEY, GRP INTEGER NOT NULL, V BIGINT NOT NULL)")]])
      (tc/with-admin-conn
        test 600000
        (fn [c]
          (locking table
            (when (empty? (tc/query c (str "SELECT ID FROM " table " WHERE ID = 0")))
              (doseq [start (range 0 row-count 500)]
                (tc/ddl! c (str "INSERT INTO " table " (ID, GRP, V) VALUES "
                                (str/join ", " (for [i (range start (min row-count (+ start 500)))]
                                                 (str "(" i ", " (mod i group-count) ", " initial ")"))))))))))))

  (invoke! [this test op]
    (or (gate/shut g op)
        (case (:f op)
          :transfer
          (let [{:keys [from to amount]} (:value op)]
            (tc/with-txn [c conn test op true]
              (tc/execute! c (str "UPDATE " table " SET V = V - ? WHERE ID = ?") (long amount) (int from))
              (tc/execute! c (str "UPDATE " table " SET V = V + ? WHERE ID = ?") (long amount) (int to))
              (:value op)))

          :read
          (let [setting (:spread-setting test)
                members (:spread-members test 3)]
            (tc/with-txn [c conn test op false]
              (tc/execute! c (str "SET " setting " = " members))
              (let [plan   (str/join "\n" (map (comp str first) (tc/query c (str "EXPLAIN " query))))
                    spread (grouped (tc/query c query))]
                (tc/execute! c (str "SET " setting " = 0"))
                (let [alone (grouped (tc/query c query))]
                  (tc/execute! c (str "SET " setting " = DEFAULT"))
                  {:spread spread, :alone alone
                   :plan-spread? (boolean (re-find #"(?i)member|remote|node" plan))})))))))

  (teardown! [this test])
  (close! [this test] (tc/drop-conn! conn)))

(defn checker
  []
  (reify checker/Checker
    (check [_ test history _]
      (let [reads  (filter #(and (= :read (:f %)) (= :ok (:type %))) (h/client-ops history))
            total  (* row-count initial)
            differ (filter #(not= (:spread (:value %)) (:alone (:value %))) reads)
            off    (filter #(not= total (reduce + (map last (:spread (:value %))))) reads)
            rows   (filter #(not= row-count (reduce + (map second (:spread (:value %))))) reads)
            down   (->> history
                        (filter #(and (= :nemesis (:process %)) (= :info (:type %))
                                      (#{:kill :pause :start :resume} (:f %))))
                        (partition-by #(contains? #{:kill :pause} (:f %)))
                        (partition-all 2)
                        (keep (fn [[faults heals]]
                                (when (#{:kill :pause} (:f (first faults)))
                                  [(:index (first faults))
                                   (if heals (:index (first heals)) Long/MAX_VALUE)]))))
            during (filter (fn [op]
                             (let [i (:index (h/invocation history op))]
                               (some (fn [[a b]] (and (< i b) (< a (:index op)))) down)))
                           reads)
            failed (->> (h/client-ops history)
                        (filter #(and (= :read (:f %)) (#{:fail :info} (:type %))))
                        (map (comp :sqlstate :error))
                        frequencies)]
        {:valid?          (and (seq reads) (empty? differ) (empty? off) (empty? rows))
         :reads           (count reads)
         :plans-spread    (count (filter (comp :plan-spread? :value) reads))
         :reads-with-a-member-down (count during)
         :differ          (vec (take 4 differ))
         :wrong-total     (vec (take 4 off))
         :wrong-row-count (vec (take 4 rows))
         :read-failures   failed}))))

(defn workload
  [opts]
  (let [g (gate/gate {:settings [(:spread-setting opts)]})]
    {:client          (Client. nil g)
     :generator       (gen/mix [(fn [_ _] {:f :transfer
                                           :value {:from (rand/long row-count)
                                                   :to (rand/long row-count)
                                                   :amount (inc (rand/long 5))}})
                                (gen/repeat {:f :read})])
     :final-generator (gen/until-ok (gen/repeat {:f :read}))
     :checker         (gate/checker g (checker))}))
