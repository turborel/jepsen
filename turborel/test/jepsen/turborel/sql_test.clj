(ns jepsen.turborel.sql-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.turborel.sql :as sql])
  (:import (java.sql SQLException)))

(deftest classify-test
  (testing "nothing commits before COMMIT is sent"
    (doseq [phase [:connect :role :body]
            state [nil "08006" "08007" "40001" "TB911" "42000" "25000"]]
      (is (= :fail (sql/classify phase true state)) [phase state])))
  (testing "a session whose database was opened again is in doubt"
    (is (= :info (sql/classify :body true "TB910")))
    (is (= :info (sql/classify :role false "TB910"))))
  (testing "a read-only commit changes nothing either way"
    (doseq [state [nil "08006" "08007" "TB920"]]
      (is (= :fail (sql/classify :commit false state)))))
  (testing "a write's commit: definite rollbacks"
    (doseq [state ["40000" "40001" "40002" "TB911"]]
      (is (= :fail (sql/classify :commit true state)) state)))
  (testing "a write's commit: indeterminate"
    (doseq [state [nil "08006" "08007" "08000" "25000" "TB915" "TB920"]]
      (is (= :info (sql/classify :commit true state)) state))))

(deftest sql-state-test
  (is (= "40001" (sql/sql-state (SQLException. "x" "40001"))))
  (is (= "08006" (sql/sql-state (RuntimeException. (SQLException. "x" "08006")))))
  (is (nil? (sql/sql-state (RuntimeException. "x")))))

(deftest reconnect-test
  (is (sql/must-reconnect? :commit (SQLException. "x" "40001")))
  (is (sql/must-reconnect? :body (SQLException. "lost" "08006")))
  (is (not (sql/must-reconnect? :body (SQLException. "conflict" "TB911"))))
  (is (sql/must-reconnect? :body (RuntimeException. "no state")))
  (is (sql/must-reconnect? :body (SQLException. "user dropped" "28000")))
  (is (sql/must-reconnect? :body (SQLException. "opened again" "TB910"))))

(deftest url-test
  (let [test {:nodes ["n1" "n2"], :ca-file "/tmp/ca.pem"}]
    (is (= (str "jdbc:turborel://n1:7422,n2:7422/?tls_mode=verify-full"
                "&tls_roots=/tmp/ca.pem&connect_timeout=5"
                "&target=read-write&load_balance=random")
           (sql/group-url test)))
    (is (= "jdbc:turborel://n2:7422/?tls_mode=verify-full&tls_roots=/tmp/ca.pem&connect_timeout=5"
           (sql/node-url test "n2")))))

(deftest result-test
  (testing "a sorted map of numbers is a value like any other, not a result"
    (is (not (instance? jepsen.turborel.sql.Result (sorted-map 1 2)))))
  (is (= {:value 1, :extra {:k 2}} (into {} (sql/result 1 {:k 2})))))
