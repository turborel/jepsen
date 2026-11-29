(ns jepsen.turborel.isolation
  "The isolation level a test's transactions run at (--isolation), and what
  each level guarantees (see doc/user/06-transactions.md):

  - :serializable reads one snapshot, taken as the transaction begins, and
    checks what it read again at commit, refusing a transaction that could
    not be serialized (SQLSTATE 40001 or TB911). On the primary it is strict
    serializable.
  - :repeatable-read reads one snapshot and checks nothing at commit: snapshot
    isolation. A row two transactions would change is refused to the second
    (TB911), so lost updates and G-single are prevented; write skew (G2-item)
    is allowed.
  - :read-committed, the database's default, gives each statement a snapshot
    of its own: G0, G1a, G1b and G1c are prevented; a transaction's statements
    may see different states (read skew, lost updates of values a transaction
    read and then wrote back).

  A check whose property a level does not guarantee is still run, and its
  result kept, but marked :expected with the reason, and not counted against
  the test."
  (:require [jepsen.checker :as checker])
  (:import (java.sql Connection)))

(def levels
  "Every level --isolation takes."
  #{:read-committed :repeatable-read :serializable})

(defn jdbc-level
  "The JDBC constant of a level."
  [level]
  (case level
    :read-committed  Connection/TRANSACTION_READ_COMMITTED
    :repeatable-read Connection/TRANSACTION_REPEATABLE_READ
    :serializable    Connection/TRANSACTION_SERIALIZABLE))

(defn elle-models
  "The Elle consistency models a level must satisfy, :required, and the
  stronger ones checked for information, :informational, each with the
  reason a failure there is expected."
  [level]
  (case level
    :serializable    {:required      [:strict-serializable]
                      :informational {}}
    :repeatable-read {:required      [:snapshot-isolation]
                      :informational {:serializable
                                      "REPEATABLE READ is snapshot isolation: it allows write skew (G2-item)"}}
    :read-committed  {:required      [:read-committed]
                      :informational {:snapshot-isolation
                                      "READ COMMITTED gives each statement its own snapshot: it allows read skew, lost updates and G-single"
                                      :serializable
                                      "READ COMMITTED gives each statement its own snapshot: it allows G-single and G2"}}))

(defn expected
  "Wraps a checker whose property the test's level does not guarantee: its
  result is kept, as :would-be-valid?, and the test stays valid, marked
  :expected with reason."
  [c reason]
  (reify checker/Checker
    (check [_ test history opts]
      (let [r (checker/check c test history opts)]
        (assoc r
               :valid?          true
               :would-be-valid? (:valid? r)
               :expected        reason)))))

(defn at-least
  "c if the test's level is one of levels, else c marked expected to break,
  for reason."
  [level levels c reason]
  (if (contains? (set levels) level)
    c
    (expected c reason)))
