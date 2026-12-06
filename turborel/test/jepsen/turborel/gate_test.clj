(ns jepsen.turborel.gate-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen [checker :as checker]
                    [history :as h]]
            [jepsen.turborel.gate :as gate]
            [jepsen.turborel.workload.read-only :as read-only]))

(def failing
  (reify checker/Checker
    (check [_ _ _ _] {:valid? false})))

(deftest a-shut-gate-skips
  (let [g (gate/gate {:settings ["NO.SUCH"]})]
    (swap! g assoc :state "no setting NO.SUCH")
    (is (= {:valid? true, :skipped "no setting NO.SUCH"}
           (checker/check (gate/checker g failing) {} [] {})))
    (is (= :ok (:type (gate/shut g {:type :invoke, :f :read}))))))

(deftest an-open-gate-checks
  (let [g (gate/gate {})]
    (swap! g assoc :state :open)
    (is (false? (:valid? (checker/check (gate/checker g failing) {} [] {}))))
    (is (nil? (gate/shut g {:type :invoke, :f :read})))))

(defn- history
  [ops]
  (h/history (map-indexed (fn [i op] (assoc op :index i, :time i)) ops)))

(deftest read-only-windows
  (let [ops [{:process 0, :type :invoke, :f :switch, :value true}
             {:process 0, :type :ok,     :f :switch, :value true}
             {:process 1, :type :invoke, :f :insert, :value 1}
             {:process 1, :type :ok,     :f :insert, :value 1}
             {:process 0, :type :invoke, :f :switch, :value false}
             {:process 0, :type :ok,     :f :switch, :value false}
             {:process 1, :type :invoke, :f :insert, :value 2}
             {:process 1, :type :ok,     :f :insert, :value 2}
             {:process 1, :type :invoke, :f :read,   :value nil}
             {:process 1, :type :ok,     :f :read,   :value #{1 2}}]
        r (checker/check (read-only/checker) {} (history ops) {})]
    (testing "the insert between the switch on and the next switch"
      (is (= [1] (map :value (:written-while-read-only r))))
      (is (false? (:valid? r))))))

(deftest read-only-overlapping-switches
  (let [ops [{:process 0, :type :invoke, :f :switch, :value false}
             {:process 1, :type :invoke, :f :switch, :value true}
             {:process 0, :type :ok,     :f :switch, :value false}
             {:process 1, :type :ok,     :f :switch, :value true}
             {:process 2, :type :invoke, :f :insert, :value 1}
             {:process 2, :type :ok,     :f :insert, :value 1}
             {:process 2, :type :invoke, :f :read,   :value nil}
             {:process 2, :type :ok,     :f :read,   :value #{1}}]
        r (checker/check (read-only/checker) {} (history ops) {})]
    (testing "a switch on that overlapped a switch off opens no window"
      (is (empty? (:written-while-read-only r)))
      (is (true? (:valid? r))))))
