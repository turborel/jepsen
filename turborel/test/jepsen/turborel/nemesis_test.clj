(ns jepsen.turborel.nemesis-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.turborel [db :as db]
                             [nemesis :as nemesis]]))

(deftest parse-faults-test
  (is (= #{:partition :kill} (nemesis/parse-faults "partition,kill")))
  (is (= nemesis/standard (nemesis/parse-faults "standard")))
  (is (= nemesis/all (nemesis/parse-faults "all")))
  (is (= #{} (nemesis/parse-faults "none")))
  (is (= #{} (nemesis/parse-faults "")))
  (is (nemesis/valid-faults? (nemesis/parse-faults "all")))
  (is (not (nemesis/valid-faults? #{:nonsense}))))

(deftest one-way-grudge-test
  (dotimes [_ 50]
    (let [nodes ["n1" "n2" "n3" "n4" "n5"]
          g     (nemesis/one-way-grudge nodes)
          [[x from]] (seq g)]
      (is (= 1 (count g)))
      (is (seq from))
      (is (not (contains? from x)))
      (is (every? (set nodes) from)))))

(deftest members-test
  (let [s (db/initial-state ["n1" "n2" "n3"])]
    (is (= {"n1" 1, "n2" 2, "n3" 3} (:members s)))
    (is (= 4 (:next s)))
    (is (= "1=n1:7423,2=n2:7423,3=n3:7423" (db/members-text (:members s))))
    (is (= "2=n2:7423,6=n1:7423" (db/members-text {"n1" 6, "n2" 2})))))

(deftest config-test
  (let [c (db/config {:tick-ms 50} 2 {"n1" 1, "n2" 2, "n3" 3})]
    (is (re-find #"(?m)^REPLICA = 2$" c))
    (is (re-find #"(?m)^MEMBERS = \"1=n1:7423,2=n2:7423,3=n3:7423\"$" c))
    (is (re-find #"(?m)^TICK_MS = 50$" c))
    (is (re-find #"(?m)^TLS = \"REQUIRED\"$" c))))

(deftest torn-write-config-test
  (let [c (db/torn-write-config {:data-dir "/var/lib/turborel/lazyfs/data"} 777)]
    (is (re-find #"(?m)^type=\"split_write\"$" c))
    (is (re-find #"(?m)^file=\"/var/lib/turborel/lazyfs/data/log/segment-0000000000.log\"$" c))
    (is (re-find #"(?m)^occurrence=777$" c))
    (is (re-find #"(?m)^persist=\[1\]$" c))))

(deftest faketime-test
  (is (= "+12s" (db/faketime-spec {:offset 12, :rate 1.0})))
  (is (= "-3s x1.25" (db/faketime-spec {:offset -3, :rate 1.25})))
  (let [w (db/wrapper-script {:faketime-monotonic :real} {:offset 0, :rate 1.0})]
    (is (re-find #"(?m)^export FAKETIME=\"\+0s\"$" w))
    (is (re-find #"(?m)^export FAKETIME_DONT_FAKE_MONOTONIC=1$" w)))
  (is (not (re-find #"DONT_FAKE" (db/wrapper-script {} {:offset 0, :rate 1.0}))))
  (is (not (re-find #"faketime" (db/wrapper-script {} nil)))))

(deftest package-test
  (testing "every fault makes a package"
    (let [pkg (nemesis/package {:db {:state (atom {})}, :faults nemesis/all, :interval 10
                                :switchover-sql "ALTER DATABASE REPLICATION PRIMARY {member}"
                                :seed-setting "REPLICATION.SEED_FROM"})]
      (is (:nemesis pkg))
      (is (:generator pkg)))))
