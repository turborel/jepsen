(ns jepsen.turborel.users-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen [checker :as checker]
                    [history :as h]]
            [jepsen.turborel.workload.users :as users]))

(defn- history
  [ops]
  (h/history (map-indexed (fn [i op] (assoc (merge {:process 0} op) :index i, :time i)) ops)))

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

(deftest forgotten-in-real-time
  (let [test {:nodes ["n1"]}
        r    (fn [ops] (:forgotten (checker/check (users/checker) test (history ops) {})))
        inv  (fn [p] {:type :invoke, :f :list, :process p, :value {:node "n1"}})
        ok   (fn [p us] {:type :ok, :f :list, :process p
                         :value {:node "n1", :role "PRIMARY", :users (into (sorted-set) us)}})]
    (testing "two lists that overlap are not ordered"
      (is (empty? (r [(inv 1) (inv 2) (ok 2 ["U1"]) (ok 1 [])]))))
    (testing "a list begun after one that listed a user must list it"
      (is (= [["U1"]] (map :forgotten (r [(inv 1) (ok 1 ["U1"]) (inv 2) (ok 2 [])])))))))
