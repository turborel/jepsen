(ns jepsen.turborel.workload.close
  "A transaction whose statement fails, then closed, never commits.

  Each :close op makes the case by hand on the primary: a connection A makes a
  row of CLOSE_LOCK of its own and holds it by an UPDATE left uncommitted; a
  connection B inserts a unique row into CLOSE_MARK, then updates A's row
  too, and waits for A's lock
  past its session's LOCKS.TIMEOUT_MS, 200 ms, failing with TB911. Then, by
  the op's :how:

  - :close         B is closed with its transaction open;
  - :rollback-fails B's read timeout is set to 1 ms, so its ROLLBACK most
                   likely fails, and B is closed after.

  A is rolled back, and a new connection looks for B's row, which must not
  be there: Connection.close rolls an open transaction back (turborel-jdbc
  sends ROLLBACK, then Terminate, or drops the connection unterminated if the
  ROLLBACK fails), whatever SESSION.COMMIT_AT_END says. :committed true is a
  failure of that."
  (:require [clojure.tools.logging :refer [info]]
            [jepsen [checker :as checker]
                    [client :as client]
                    [generator :as gen]
                    [history :as h]
                    [util :as util]]
            [jepsen.turborel.sql :as sql])
  (:import (java.sql Connection)))

(def next-mark (atom 0))

(defn- conn!
  ^Connection [test]
  (let [c (sql/open! test (sql/group-url test))]
    (sql/execute! c "SET LOCKS.WAIT = 'ON'")
    (sql/execute! c "SET LOCKS.TIMEOUT_MS = 200")
    c))

(defrecord Client []
  client/Client
  (open! [this test node] this)

  (setup! [this test]
    (sql/create-tables!
      test [["CLOSE_LOCK" "CREATE TABLE CLOSE_LOCK (ID BIGINT PRIMARY KEY, N BIGINT NOT NULL)"]
            ["CLOSE_MARK" "CREATE TABLE CLOSE_MARK (ID BIGINT PRIMARY KEY)"]]))

  (invoke! [this test op]
    (let [how  (:value op)
          mark (swap! next-mark inc)
          a    (volatile! nil)
          b    (volatile! nil)]
      (try
        (vreset! a (conn! test))
        (vreset! b (conn! test))
        ; A row of this case's own, committed, then held by A.
        (sql/execute! @a "INSERT INTO CLOSE_LOCK (ID, N) VALUES (?, 0)" (long mark))
        (.commit ^Connection @a)
        (sql/execute! @a "UPDATE CLOSE_LOCK SET N = N + 1 WHERE ID = ?" (long mark))
        (sql/execute! @b "INSERT INTO CLOSE_MARK (ID) VALUES (?)" (long mark))
        (let [blocked (try (sql/execute! @b "UPDATE CLOSE_LOCK SET N = N + 1 WHERE ID = ?" (long mark))
                           nil
                           (catch java.sql.SQLException e (.getSQLState e)))
              rolled  (when (= :rollback-fails how)
                        (.setNetworkTimeout ^Connection @b sql/direct-executor 1)
                        (try (.rollback ^Connection @b) :rolled-back
                             (catch Exception e :rollback-failed)))]
          (util/meh (.close ^Connection @b))
          (util/meh (.rollback ^Connection @a))
          (util/meh (.close ^Connection @a))
          (let [seen (sql/with-admin-conn
                       test 30000
                       (fn [c] (seq (sql/query c "SELECT ID FROM CLOSE_MARK WHERE ID = ?" (long mark)))))]
            (assoc op :type :ok
                   :value {:how how, :mark mark, :blocked blocked, :rollback rolled
                           :committed (boolean seen)})))
        (catch Exception e
          (some-> @b sql/close!)
          (some-> @a sql/close!)
          (assoc op :type :fail, :error (sql/error-of :setup e))))))

  (teardown! [this test])
  (close! [this test]))

(defn checker
  []
  (reify checker/Checker
    (check [_ test history _]
      (let [oks       (filter #(and (= :close (:f %)) (= :ok (:type %))) (h/client-ops history))
            committed (filter (comp :committed :value) oks)
            ; Only a case whose update was refused, TB911, is the case made.
            made      (filter #(= "TB911" (:blocked (:value %))) oks)]
        {:valid?          (and (empty? committed) (boolean (seq made)))
         :cases           (count oks)
         :cases-made      (frequencies (map (fn [op] [(:how (:value op)) (:rollback (:value op))])
                                            made))
         :blocked-states  (frequencies (map (comp :blocked :value) oks))
         :committed       (vec (take 16 committed))}))))

(defn workload
  [opts]
  {:client    (Client.)
   :generator (->> (gen/mix [(gen/repeat {:f :close, :value :close})
                             (gen/repeat {:f :close, :value :rollback-fails})])
                   (gen/stagger 0.2))
   :checker   (checker)})
