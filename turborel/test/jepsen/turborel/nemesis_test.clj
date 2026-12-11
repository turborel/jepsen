(ns jepsen.turborel.nemesis-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.generator :as gen]
            [jepsen.generator.test :as gt]
            [jepsen [checker :as checker]
                    [history :as h]]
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

(defn- nemesis-history
  [ops]
  (h/history (map-indexed (fn [i op] (assoc op :index i, :time i, :process :nemesis, :type :info))
                          ops)))

(def removal
  [{:f :remove-member, :value nil}
   {:f :remove-member, :value {:removed "n5", :number 5, :afterwards :serving
                               :answer :answered}}])

(defn- members-verdict
  [ops]
  (checker/check (nemesis/member-checker) {:nodes ["n1" "n2" "n3" "n4" "n5"]}
                 (nemesis-history ops) {}))

(deftest removed-member-serving-test
  (testing "a removed member that reached the group and served fails"
    (let [r (members-verdict removal)]
      (is (false? (:valid? r)))
      (is (= 1 (count (:removed-serving r))))))
  (testing "so does one cut off by a partition healed before its removal"
    (is (false? (:valid? (members-verdict
                           (concat [{:f :start-partition, :value :one}
                                    {:f :start-partition
                                     :value [:isolated {"n5" #{"n1" "n2" "n3" "n4"}
                                                        "n1" #{"n5"} "n2" #{"n5"}
                                                        "n3" #{"n5"} "n4" #{"n5"}}]}
                                    {:f :stop-partition, :value nil}
                                    {:f :stop-partition, :value :network-healed}]
                                   removal))))))
  (testing "one a partition cut off another node alone fails"
    (is (false? (:valid? (members-verdict
                           (concat [{:f :start-partition, :value :one}
                                    {:f :start-partition
                                     :value [:isolated {"n2" #{"n1" "n3" "n4" "n5"}
                                                        "n1" #{"n2"} "n3" #{"n2"}
                                                        "n4" #{"n2"} "n5" #{"n2"}}]}]
                                   removal))))))
  (testing "one cut off from a majority from its removal until it served is told"
    (let [r (members-verdict
              (concat [{:f :start-partition, :value :one}
                       {:f :start-partition
                        :value [:isolated {"n5" #{"n1" "n2" "n3" "n4"}
                                           "n1" #{"n5"} "n2" #{"n5"}
                                           "n3" #{"n5"} "n4" #{"n5"}}]}]
                      removal))]
      (is (true? (:valid? r)))
      (is (= 1 (count (:removed-serving-cut-off r))))))
  (testing "as is one whose majority was paused"
    (is (true? (:valid? (members-verdict
                          (concat [{:f :pause, :value :majority}
                                   {:f :pause, :value {"n1" :paused, "n2" :paused, "n3" :paused}}]
                                  removal)))))))

(deftest readdress-from-primary-test
  (let [move [{:f :readdress, :value nil}
              {:f :readdress, :value {:node "n3", :old "a", :new "b", :primary-before "n2"
                                      :rejoined-ms nil}}]
        r    (fn [ops] (checker/check (nemesis/readdress-checker) {:nodes ["n1" "n2" "n3" "n4" "n5"]}
                                      (nemesis-history ops) {}))]
    (testing "a moved member that never rejoined fails"
      (is (false? (:valid? (r move)))))
    (testing "unless a partition held it from the primary"
      (is (true? (:valid? (r (concat [{:f :start-partition, :value :one}
                                      {:f :start-partition
                                       :value [:isolated {"n3" #{"n2" "n4"}, "n2" #{"n3"}, "n4" #{"n3"}}]}]
                                     move))))))))

(deftest readdress-primary-after-test
  (let [move [{:f :readdress, :value nil}
              {:f :readdress, :value {:node "n1", :old "a", :new "b", :primary-before nil
                                      :primary-after "n4", :rejoined-ms nil}}]
        r    (fn [ops] (:valid? (checker/check (nemesis/readdress-checker) {:nodes ["n1" "n2" "n3" "n4" "n5"]}
                                               (nemesis-history ops) {})))]
    (testing "with no primary as the move began, a member that never rejoined fails"
      (is (false? (r move))))
    (testing "unless a partition held it from the primary as its wait ended"
      (is (true? (r (concat [{:f :start-partition
                              :value [:isolated {"n1" #{"n4" "n5"}, "n4" #{"n1"}, "n5" #{"n1"}}]}]
                            move)))))))

(deftest readdress-damaged-test
  (let [move [{:f :readdress, :value nil}
              {:f :readdress, :value {:node "n2", :old "a", :new "b", :primary-before "n1"
                                      :rejoined-ms nil}}]
        r    (fn [ops] (:valid? (checker/check (nemesis/readdress-checker) {:nodes ["n1" "n2" "n3"]}
                                               (nemesis-history ops) {})))]
    (testing "a member whose disk is full is excused"
      (is (true? (r (concat [{:f :fill-disk, :value :one} {:f :fill-disk, :value {"n2" {:filled 1}}}] move)))))
    (testing "not once the disk is freed"
      (is (false? (r (concat [{:f :fill-disk, :value {"n2" {:filled 1}}} {:f :free-disk, :value {"n2" :freed}}] move)))))
    (testing "a member whose files were corrupted is excused"
      (is (true? (r (concat [{:f :bitflip, :value {"n2" {:file "x"}}}] move)))))))

(deftest quorum-possible-test
  (let [ms ["n1" "n2" "n3" "n4" "n5"]
        st {:disk #{}, :down #{}, :paused #{}, :grudge nil, :in-doubt #{}}]
    (testing "a healthy group"
      (is (nemesis/quorum-possible? st ms)))
    (testing "two full disks of five leave a quorum, three do not"
      (is (nemesis/quorum-possible? (assoc st :disk #{"n1" "n2"}) ms))
      (is (not (nemesis/quorum-possible? (assoc st :disk #{"n1" "n2" "n3"}) ms))))
    (testing "full disks and a kill together"
      (is (not (nemesis/quorum-possible? (assoc st :disk #{"n1" "n2"} :down #{"n3"}) ms))))
    (testing "a partition leaving no linked majority of the writable"
      (is (not (nemesis/quorum-possible?
                 (assoc st :disk #{"n5"}
                        :grudge {"n1" #{"n3" "n4"}, "n2" #{"n3" "n4"}, "n3" #{"n1" "n2"}, "n4" #{"n1" "n2"}})
                 ms))))
    (testing "members linked only through others are no quorum, as no primary hears each"
      (is (not (nemesis/quorum-possible?
                 (assoc st :grudge {"n1" #{"n2" "n3" "n5"}, "n2" #{"n1" "n3" "n4" "n5"},
                                    "n4" #{"n2" "n5"}, "n5" #{"n1" "n2" "n4"}})
                 ms)))
      (is (nemesis/quorum-possible? (assoc st :grudge {"n1" #{"n2"}, "n2" #{"n1"}}) ms)))
    (testing "a member in doubt counts toward the quorum and cannot be relied on"
      (is (not (nemesis/quorum-possible? (assoc st :disk #{"n2"} :in-doubt #{"n4"})
                                         ["n1" "n2" "n3"]))))))

(deftest partitions-add-up-test
  (let [one    {"n1" #{"n2" "n5"}, "n2" #{"n1" "n3"}, "n3" #{"n2" "n4"},
                "n4" #{"n3" "n5"}, "n5" #{"n1" "n4"}}
        other  {"n1" #{"n3" "n5"}, "n2" #{"n3" "n4"}, "n3" #{"n1" "n2"},
                "n4" #{"n2" "n5"}, "n5" #{"n1" "n4"}}
        op     (fn [g] {:f :start-partition, :value [:isolated g]})
        both   (reduce nemesis/grudge-after nil [(op one) (op other)])
        ms     ["n1" "n2" "n4" "n5"]
        st     {:disk #{}, :down #{}, :paused #{}, :in-doubt #{}, :joining #{}}
        can?   (fn [g] (nemesis/quorum-possible? (assoc st :grudge g) ms))]
    (testing "a partition cut over another leaves what both drop dropped"
      (is (= {"n1" #{"n2" "n3" "n5"}, "n2" #{"n1" "n3" "n4"}, "n3" #{"n1" "n2" "n4"},
              "n4" #{"n2" "n3" "n5"}, "n5" #{"n1" "n4"}}
             both)))
    (testing "a ring leaves its members linked in a chain, no quorum each hears directly"
      (is (not (can? one)))
      (is (not (can? other)))
      (is (not (can? both))))
    (testing "healing the network ends both"
      (is (nil? (nemesis/grudge-after both {:f :stop-partition, :value :network-healed})))
      (is (nil? (nemesis/grudge-after both {:f :depose, :value {:deposed "n1", :primary "n2"}})))
      (is (nil? (nemesis/grudge-after both {:f :readdress, :value {:healed-first true}}))))
    (testing "a partition skipped cuts nothing"
      (is (= both (nemesis/grudge-after both {:f :start-partition, :value {:skipped :no-writable-quorum,
                                                                          :impaired st}}))))
    (testing "an op that heals nothing leaves both"
      (is (= both (nemesis/grudge-after both {:f :stop-partition, :value nil})))
      (is (= both (nemesis/grudge-after both {:f :depose, :value :no-primary})))
      (is (= both (nemesis/grudge-after both {:f :readdress, :value {:healed-first false}}))))))

(deftest kept-targets-test
  (let [ms ["n1" "n2" "n3" "n4" "n5"]
        st {:disk #{"n1"}, :down #{}, :paused #{}, :grudge nil, :in-doubt #{}}]
    (testing "a fill takes targets only while a quorum is left"
      (is (= ["n2"] (nemesis/kept-targets st ms :disk ["n2" "n3" "n4"]))))
    (testing "with a node down, none"
      (is (empty? (nemesis/kept-targets (assoc st :down #{"n2" "n3"}) ms :disk ["n4"]))))))

(deftest readdress-no-moves-test
  (testing "a run whose moves were all skipped is not a pass"
    (is (false? (:valid? (checker/check (nemesis/readdress-checker) {:nodes ["n1" "n2" "n3"]}
                                        (nemesis-history [{:f :readdress, :value nil}
                                                          {:f :readdress, :value {:node "n1", :skipped :no-writable-quorum}}])
                                        {}))))))

(deftest file-fault-skip-test
  (let [members #{"n2" "n3" "n4" "n5"}
        e       (fn [node err]
                  (ex-info (str "Command exited with non-zero status 1 on node " node
                                ":\nsudo bitflip\n\nSTDERR:\n" err)
                           {}))]
    (testing "a node no longer a member is :removed"
      (is (= :removed (:skipped (nemesis/file-fault-skip
                                  members (e "n1" "open : no such file or directory"))))))
    (testing "a member whose directory is being made again is :rebuilding"
      (is (= {:skipped :rebuilding, :node "n3"}
             (select-keys (nemesis/file-fault-skip
                            members (e "n3" "find: '/var/lib/turborel/data/log': No such file or directory"))
                          [:skipped :node]))))
    (testing "any other failure is not a skip"
      (is (nil? (nemesis/file-fault-skip members (e "n3" "Permission denied")))))))

(deftest at-time-test
  (testing "the due op goes before the mix's next op once the nemesis is free"
    (let [ops (gt/simulate
                (gen/nemesis
                  (nemesis/at-time (gen/limit 5 (gen/repeat {:type :info, :f :x}))
                                   60 {:type :info, :f :readdress}))
                (fn [_ op] (-> op (assoc :type :ok) (update :time + 30000000000))))]
      (is (= [:x :x :readdress :x :x :x]
             (map :f (filter #(= :info (:type %)) ops)))))))

(deftest quorum-joining-test
  (let [ms ["n3" "n4" "n5" "n2"]
        st {:disk #{}, :down #{}, :paused #{"n3"}, :grudge nil, :in-doubt #{}, :joining #{}}]
    (testing "three of four members writable is a quorum"
      (is (nemesis/quorum-possible? st ms)))
    (testing "not when one of them was just added and has not joined"
      (is (not (nemesis/quorum-possible? (assoc st :joining #{"n2"}) ms))))))
