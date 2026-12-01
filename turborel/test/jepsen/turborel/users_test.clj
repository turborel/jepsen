(ns jepsen.turborel.users-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen [checker :as checker]
                    [history :as h]]
            [jepsen.turborel.workload.users :as users]))

(defn- history
  [ops]
  (h/history (map-indexed (fn [i op] (assoc op :index i, :time i, :process 0)) ops)))

(defn- listed
  [node us]
  {:type :ok, :f :list, :value {:node node, :role "BACKUP", :users (into (sorted-set) us)}})

(deftest one-node-alone
  (let [test {:nodes ["n1" "n2" "n3"]}
        r    (fn [ops] (checker/check (users/checker) test (history ops) {}))]
    (testing "a user every node lists"
      (is (empty? (:on-one-node-alone
                    (r [(listed "n1" ["U1"]) (listed "n2" ["U1"]) (listed "n3" ["U1"])])))))
    (testing "a user one node alone lists"
      (let [res (r [(listed "n1" ["U1" "U2"]) (listed "n2" ["U1"]) (listed "n3" ["U1"])])]
        (is (= {"U2" "n1"} (:on-one-node-alone res)))
        (is (false? (:valid? res)))))))
