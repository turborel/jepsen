(ns jepsen.turborel.workload.counter
  "A counter, one row of COUNTER, incremented by UPDATE ... SET N = N + ? and
  read, checked by jepsen.checker/counter: each read lies between the sum of
  the increments acknowledged before it began and the sum of those attempted
  before it ended."
  (:require [jepsen [checker :as checker]
                    [client :as client]
                    [generator :as gen]
                    [random :as rand]]
            [jepsen.turborel.client :as tc]))

(def table "COUNTER")

(defrecord Client [conn]
  client/Client
  (open! [this test node] (assoc this :conn (tc/conn-state node)))

  (setup! [this test]
    (tc/create-tables!
      test [[table (str "CREATE TABLE " table " (ID INTEGER PRIMARY KEY, N BIGINT NOT NULL)")]])
    (tc/with-admin-conn
      test 180000
      (fn [c]
        (locking table
          (when (empty? (tc/query c (str "SELECT ID FROM " table)))
            (tc/execute! c (str "INSERT INTO " table " (ID, N) VALUES (0, 0)")))))))

  (invoke! [this test op]
    (case (:f op)
      :add  (tc/with-txn [c conn test op true]
              (when (not= 1 (tc/execute! c (str "UPDATE " table " SET N = N + ? WHERE ID = 0")
                                          (long (:value op))))
                (tc/abort! :no-row))
              (:value op))
      :read (tc/with-txn [c conn test op false]
              (long (ffirst (tc/query c (str "SELECT N FROM " table " WHERE ID = 0")))))))

  (teardown! [this test])
  (close! [this test] (tc/drop-conn! conn)))

(defn workload
  [opts]
  {:client          (Client. nil)
   :generator       (gen/mix [(fn [_ _] {:f :add, :value (inc (rand/long 5))})
                              (gen/repeat {:f :read})])
   :final-generator (gen/until-ok (gen/repeat {:f :read}))
   :checker         (checker/counter)})
