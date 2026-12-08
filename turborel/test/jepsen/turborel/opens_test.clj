(ns jepsen.turborel.opens-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.turborel :as t]))

(deftest last-start-failure-test
  (testing "a last start that listens is no failure"
    (is (nil? (t/last-start-failure
                ["2026-12-08 16:54:19 Jepsen starting  /opt/turborel/run"
                 "turboreld: cannot open /var/lib/turborel/data: SQLCODE -910"
                 "2026-12-08 16:55:01 Jepsen starting  /opt/turborel/run"
                 "turboreld: listening at 0.0.0.0:7422"]))))
  (testing "a last start refused is"
    (is (= "turboreld: cannot open /var/lib/turborel/data: SQLCODE -910"
           (t/last-start-failure
             ["2026-12-08 16:54:07 Jepsen starting  /opt/turborel/run"
              "turboreld: listening at 0.0.0.0:7422"
              "2026-12-08 16:54:19 Jepsen starting  /opt/turborel/run"
              "turboreld: cannot open /var/lib/turborel/data: SQLCODE -910"])))))
