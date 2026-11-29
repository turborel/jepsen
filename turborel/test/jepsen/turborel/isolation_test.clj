(ns jepsen.turborel.isolation-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.turborel.isolation :as isolation]))

(deftest models-test
  (is (= [:strict-serializable] (:required (isolation/elle-models :serializable))))
  (is (= [:snapshot-isolation] (:required (isolation/elle-models :repeatable-read))))
  (is (= [:read-committed] (:required (isolation/elle-models :read-committed))))
  (is (empty? (:informational (isolation/elle-models :serializable))))
  (is (contains? (:informational (isolation/elle-models :read-committed)) :serializable)))

(def failing
  (reify checker/Checker
    (check [_ _ _ _] {:valid? false, :found :something})))

(deftest expected-test
  (let [r (checker/check (isolation/expected failing "why") {} [] {})]
    (is (true? (:valid? r)))
    (is (false? (:would-be-valid? r)))
    (is (= "why" (:expected r)))
    (is (= :something (:found r))))
  (testing "a level that promises the property keeps the checker as it is"
    (is (identical? failing (isolation/at-least :serializable [:serializable] failing "x")))
    (is (not (identical? failing (isolation/at-least :read-committed [:serializable] failing "x"))))))
