(ns jepsen.turborel.workload.bank
  "Transfers between accounts, each a row of BANK, whose total must never
  change, and no balance go below zero (jepsen.tests.bank).

  Half the transfers read the source's balance and give up if it is too low;
  the others subtract regardless, and the table's CHECK (BALANCE >= 0) must
  refuse the overdraft (SQLSTATE class 23). Both refusals are definite
  failures. A :read reads every account by one SELECT, a :read-each reads
  them one statement each, both read-only transactions whose totals are
  checked; the final read reads them once every fault is healed.

  At READ COMMITTED each statement reads a snapshot of its own, so a
  :read-each may see a transfer half done (read skew): its check is kept
  there, but expected to break."
  (:require [clojure.tools.logging :refer [info]]
            [jepsen [client :as client]
                    [generator :as gen]
                    [random :as rand]]
            [jepsen [checker :as checker]
                    [history :as h]]
            [jepsen.tests.bank :as bank]
            [jepsen.turborel [isolation :as isolation]
                             [sql :as sql]]))

(def table "BANK")

(defrecord Client [conn]
  client/Client
  (open! [this test node] (assoc this :conn (sql/conn-state node)))

  (setup! [this test]
    (sql/create-tables!
      test [[table (str "CREATE TABLE " table " (ID INTEGER PRIMARY KEY, "
                        "BALANCE BIGINT NOT NULL, CHECK (BALANCE >= 0))")]])
    (sql/with-admin-conn
      test 180000
      (fn [c]
        (locking table
          (when (empty? (sql/query c (str "SELECT ID FROM " table)))
            (let [accts (:accounts test)
                  each  (quot (:total-amount test) (count accts))]
              (info "opening" (count accts) "accounts of" each)
              (doseq [a accts]
                (sql/execute! c (str "INSERT INTO " table " (ID, BALANCE) VALUES (?, ?)")
                              (int a) (long each)))))))))

  (invoke! [this test op]
    (case (:f op)
      :read
      (sql/with-txn [c conn test op false]
        (into (sorted-map)
              (map (fn [[id bal]] [(long id) (long bal)]))
              (sql/query c (str "SELECT ID, BALANCE FROM " table))))

      :read-each
      (sql/with-txn [c conn test op false]
        (into (sorted-map)
              (map (fn [a]
                     [(long a) (sql/->long (ffirst (sql/query c (str "SELECT BALANCE FROM " table
                                                                     " WHERE ID = ?")
                                                              (int a))))]))
              (:accounts test)))

      :transfer
      (let [{:keys [from to amount]} (:value op)
            checked? (:checked? op)]
        (sql/with-txn [c conn test op true]
          (when checked?
            (let [b (sql/->long (ffirst (sql/query c (str "SELECT BALANCE FROM " table
                                                          " WHERE ID = ?")
                                                   (int from))))]
              (when (or (nil? b) (< b amount))
                (sql/abort! {:insufficient b}))))
          (let [n (sql/execute! c (str "UPDATE " table " SET BALANCE = BALANCE - ? WHERE ID = ?")
                                (long amount) (int from))]
            (when (not= 1 n) (sql/abort! {:from-rows n})))
          (let [n (sql/execute! c (str "UPDATE " table " SET BALANCE = BALANCE + ? WHERE ID = ?")
                                (long amount) (int to))]
            (when (not= 1 n) (sql/abort! {:to-rows n})))
          (:value op)))))

  (teardown! [this test])
  (close! [this test] (sql/drop-conn! conn)))

(defn read-each-checker
  "The bank checker over the :read-each ops, as if they were reads."
  []
  (let [c (bank/checker {:negative-balances? false})]
    (reify checker/Checker
      (check [_ test history opts]
        (checker/check c test
                       (h/map (fn [op]
                                (case (:f op)
                                  :read      (assoc op :f :read-by-one-select)
                                  :read-each (assoc op :f :read)
                                  op))
                              history)
                       opts)))))

(defn workload
  [opts]
  (let [b (bank/test {:negative-balances? false})]
    {:client          (Client. nil)
     :accounts        (vec (range 8))
     :total-amount    80
     :max-transfer    10
     :checker         (checker/compose
                        {:read      (:checker b)
                         :read-each (isolation/at-least
                                      (:isolation opts) [:repeatable-read :serializable]
                                      (read-each-checker)
                                      "READ COMMITTED reads each account in a snapshot of its own statement, so a transfer may be seen half done")})
     :generator       (gen/map (fn [op]
                                 (case (:f op)
                                   :transfer (assoc op :checked? (rand/bool))
                                   :read     (if (rand/bool) op (assoc op :f :read-each))
                                   op))
                               (bank/generator))
     :final-generator (gen/until-ok (gen/repeat {:f :read}))}))
