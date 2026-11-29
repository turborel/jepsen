(ns jepsen.turborel.verdict-test
  (:require [clojure.test :refer [deftest is]]
            [jepsen.turborel.verdict :as v]))

(deftest summary-test
  (let [r {:valid? false
           :workload {:valid? false
                      :strict-serializable {:valid? false, :anomaly-types [:G-single-item-realtime]}
                      :serializable {:valid? true, :would-be-valid? false, :expected "why"
                                     :anomaly-types [:G2-item]}}
           :recovery {:valid? :unknown, :error "no final op"}
           :perf {:valid? true}}
        s (v/summary r)]
    (is (= false (:valid s)))
    (is (= [{:check "workload/strict-serializable", :found ["G-single-item-realtime"]}] (:failed s)))
    (is (= [{:check "recovery", :why "no final op"}] (:unknown s)))
    (is (= [{:found ["G2-item"], :why "why"}] (:expected s)))))

(deftest sorted-maps-test
  (let [r {:valid? false
           :workload {:valid? false, :duplicated {:identity (sorted-map 66 2)}}}]
    (is (= [{:check "workload", :found ["duplicated"]}] (:failed (v/summary r))))))

(deftest zero-counts-test
  (let [r {:valid? false
           :workload {:valid? false
                      :duplicated {:identity (sorted-map 66 2), :sequence {}}
                      :lost {:sequence 0, :identity 0}}}]
    (is (= ["duplicated"] (:found (first (:failed (v/summary r))))))))
