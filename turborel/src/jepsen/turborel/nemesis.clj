(ns jepsen.turborel.nemesis
  "The faults the suite injects, as jepsen.nemesis.combined packages: those
  combined has (process kills and pauses, clocks, packets, file corruption),
  and the suite's own: partitions of more shapes, flapping partitions, a full
  disk, a restart of the whole group, and changes of the group's members by
  ALTER DATABASE REPLICATION MEMBERS (doc/operator/09-replication.md).

  Faults are named by --nemesis, comma-separated; see `fault-names` and the
  sets `standard` and `all`."
  (:require [clojure.java.shell :as shell]
            [clojure.set :as set]
            [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
            [jepsen [checker :as checker]
                    [control :as c]
                    [db :as jdb]
                    [generator :as gen]
                    [history :as h]
                    [nemesis :as n]
                    [net :as net]
                    [random :as rand]
                    [util :as util :refer [meh]]]
            [jepsen.control.util :as cu]
            [jepsen.nemesis.combined :as nc]
            [jepsen.turborel [db :as db]
                             [client :as tc]
                             [gate :as gate]]))

(def fault-names
  "Every fault --nemesis may name."
  #{:partition          ; halves, one node, a third, overlapping majorities, a bridge, the primary, one-way
    :partition-primary  ; the primary isolated alone
    :partition-ring     ; overlapping majorities and a bridge node
    :partition-one-way  ; one node hears none of some others, which still hear it
    :depose             ; the primary isolated until another member is primary, then healed at once
    :flap               ; partitions started and healed every second or two
    :kill               ; SIGKILL of one node, the primary, a majority or all, then a restart
    :kill-primary       ; SIGKILL of the primary
    :kill-all           ; SIGKILL of every node at once
    :watch-replicas     ; no fault: every 5 s, the REPLICAS rows each node reports, kept in the history
    :slow-majority      ; 200 ms ±100 ms of delay on a majority's packets, from 5 s on, until healed
    :restart-cluster    ; the whole group stopped by SIGTERM and started again, every 60 s or so
    :remove-first       ; one member removed 10 s in, and never added back
    :lazyfs             ; kill, losing every write the node did not fsync
    :torn-write         ; on lazyfs, one node's log write torn: a part persisted, then lazyfs crashes
    :pause              ; SIGSTOP of one node, the primary or a majority, then SIGCONT
    :pause-primary      ; SIGSTOP of the primary
    :clock              ; clocks bumped, strobed and reset (jepsen.nemesis.time)
    :packet             ; latency, loss, duplication and reordering (tc netem)
    :file-corruption    ; bit flips in a node's data files, its log's files truncated
    :disk-full          ; a node's data file system filled
    :disk-full-majority ; a majority's, the primary's among them, each until it fails a write
    :member             ; a member removed, a node added under a new number, a number reused (refused)
    :switchover         ; primacy handed to a named, caught-up member (skipped without --switchover-sql's statement)
    :seed               ; a member removed, then added again from a backup of the primary (skipped without --seed-setting)
    :readdress          ; a member stopped, moved to a new address on the network, and started again
    :restart})          ; the whole group stopped by SIGTERM and started, or restarted node by node

(def standard
  "The standard faults."
  #{:partition :kill :pause})

(def all
  "Every fault but seed, which makes a member from a backup in a directory
  that must not be there yet, as no lazyfs mount allows; watch-replicas,
  which is no fault; and slow-majority, restart-cluster and remove-first,
  fixed schedules of faults all has already, for isolating one."
  (disj fault-names :seed :watch-replicas :slow-majority :restart-cluster :remove-first))

(defn parse-faults
  "Parses --nemesis: fault names and the set names standard, all and none."
  [s]
  (->> (str/split (str s) #",")
       (map str/trim)
       (remove str/blank?)
       (map keyword)
       (mapcat (fn [k]
                 (case k
                   :standard standard
                   :all      all
                   :none     []
                   [k])))
       set))

(defn valid-faults?
  [faults]
  (every? fault-names faults))

(declare impaired quorum-possible? refresh-joining!)

;; Partitions

(defn one-way-grudge
  "One node, picked at random, drops what some of the others send it, while
  they still hear it."
  [nodes]
  (let [[x & others] (rand/shuffle nodes)
        from         (take (inc (rand/long (count others))) others)]
    {x (set from)}))

(defn partition-specs
  [faults]
  (cond-> []
    (:partition faults)         (into [:one :majority :minority-third
                                       :majorities-ring :primaries :bridge
                                       :one-way])
    (:partition-primary faults) (conj :primaries)
    (:partition-ring faults)    (into [:majorities-ring :bridge])
    (:partition-one-way faults) (conj :one-way)))

(defn partition-value
  "The :value of a start-partition op: a spec combined's grudge reads, or a
  grudge computed here for the shapes it does not know."
  [test spec]
  (case spec
    :bridge  (n/bridge (rand/shuffle (:nodes test)))
    :one-way (one-way-grudge (:nodes test))
    spec))

(defn partition-package
  [{:keys [faults db interval]}]
  (let [specs  (partition-specs faults)
        specs  (if (and (empty? specs) (:flap faults))
                 [:one :majority :primaries]
                 specs)
        start  (fn [test _]
                 (let [spec (rand/nth specs)]
                   {:type :info, :f :start-partition, :spec spec,
                    :value (partition-value test spec)}))
        stop   {:type :info, :f :stop-partition, :value nil}
        normal (->> (gen/flip-flop start (gen/repeat stop))
                    (gen/stagger interval))
        ; A burst of partitions started and healed every second or so, for
        ; ten seconds, then a quiet interval.
        flap   (gen/cycle
                 (gen/phases
                   (->> (gen/flip-flop start (gen/repeat stop))
                        (gen/stagger 1)
                        (gen/time-limit 10))
                   stop
                   (gen/sleep interval)))
        any?   (seq specs)
        g      (cond (and (:flap faults)
                          (seq (partition-specs faults))) (gen/any normal flap)
                     (:flap faults)                      flap
                     any?                                normal)]
    {:generator       (when (and any? g) g)
     :final-generator (when any? stop)
     :nemesis         (nc/partition-nemesis db)
     :perf            #{{:name  "partition"
                         :start #{:start-partition}
                         :stop  #{:stop-partition}
                         :color "#E9DCA0"}}}))

;; A primary deposed

(defn- await-primary
  "The node of nodes that says it is primary, waiting up to 30 seconds, or nil."
  [test nodes]
  (let [deadline (+ (System/currentTimeMillis) 30000)]
    (loop []
      (or (some (fn [n] (when (= "PRIMARY" (:role (db/node-role test n))) n)) nodes)
          (when (< (System/currentTimeMillis) deadline)
            (Thread/sleep 250)
            (recur))))))

(defn depose-nemesis
  "Isolates the primary until another member says it is primary, then heals
  the network at once. The deposed primary hears of the new view and opens
  its database again in place, while the statements its sessions began
  before the partition are still in flight."
  [db]
  (reify
    n/Reflection
    (fs [_] #{:depose})

    n/Nemesis
    (setup! [this test] this)

    (invoke! [_ test op]
      (if-let [p (db/primary test db)]
        (let [others (remove #{p} (keys (:members @(:state db))))]
          (net/drop-all! test (n/complete-grudge [[p] others]))
          (let [q (try (await-primary test others)
                       (finally (net/heal! (:net test) test)))]
            (assoc op :value {:deposed p, :primary q})))
        (assoc op :value :no-primary)))

    (teardown! [_ test] (net/heal! (:net test) test))))

(defn depose-package
  [{:keys [faults db interval]}]
  {:generator (when (:depose faults)
                (->> (gen/repeat {:type :info, :f :depose})
                     (gen/stagger interval)))
   :nemesis   (depose-nemesis db)
   :perf      #{{:name  "depose"
                 :fs    #{:depose}
                 :start #{}
                 :stop  #{}
                 :color "#A0C8E9"}}})

;; A full disk

(defn fill-disk!
  "Fills the file system the node's data lives on, but for a few pages."
  []
  (c/su
    (let [avail (-> (c/exec :df "--output=avail" :-B1 db/base-dir)
                    str/split-lines
                    last
                    str/trim
                    parse-long)
          size  (max 0 (- avail 16384))]
      (meh (c/exec :fallocate :-l size db/fill-file))
      {:filled size})))

(defn free-disk!
  []
  (c/su (meh (c/exec :rm :-f db/fill-file)))
  :freed)

(defn enospc-count
  "How many writes turboreld has logged failing for want of space."
  []
  ; grep exits 1, counting none.
  (c/su (try (parse-long (str/trim (c/exec :grep :-c "No space left" db/log-file)))
             (catch Exception _ 0))))

(defn fill-majority!
  "Fills the data file systems of a majority of the members, the primary
  among them, and holds each full until its turboreld logs a write failed
  for want of space, or 30 s pass; then frees them. Returns, for each node,
  what was filled and whether a write failed."
  [test db]
  (let [members (vec (keys (:members @(:state db))))
        primary (db/primary test db)
        others  (rand/shuffle (remove #{primary} members))
        nodes   (vec (take (inc (quot (count members) 2))
                           (if primary (cons primary others) others)))
        before  (c/on-nodes test nodes (fn [_ _] (enospc-count)))
        filled  (c/on-nodes test nodes (fn [_ _] (fill-disk!)))
        failed  (c/on-nodes test nodes
                            (fn [_ node]
                              (loop [i 0]
                                (cond (< (get before node 0) (enospc-count)) true
                                      (< i 60) (do (Thread/sleep 500) (recur (inc i)))
                                      :else false))))]
    (c/on-nodes test nodes (fn [_ _] (free-disk!)))
    (into (sorted-map)
          (map (fn [n] [n (assoc (get filled n) :write-failed (get failed n)
                                 :primary (= n primary))]))
          nodes)))

(defn disk-nemesis
  [db]
  (reify
    n/Reflection
    (fs [_] #{:fill-disk :free-disk :fill-disk-majority})

    n/Nemesis
    (setup! [this test] this)

    (invoke! [_ test op]
      (case (:f op)
        :fill-disk (let [nodes (nc/db-nodes test db (:value op))]
                     (assoc op :value (c/on-nodes test nodes
                                                  (fn [_ _] (fill-disk!)))))
        :free-disk (assoc op :value (c/on-nodes test (fn [_ _] (free-disk!))))
        :fill-disk-majority (assoc op :value (fill-majority! test db))))

    (teardown! [_ test]
      (meh (c/on-nodes test (fn [_ _] (free-disk!)))))))

(defn disk-package
  [{:keys [faults db interval]}]
  (let [needed? (or (:disk-full faults) (:disk-full-majority faults))
        fill    (fn [_ _] {:type :info, :f :fill-disk
                           :value (rand/nth [:one :primaries :minority])})
        free    {:type :info, :f :free-disk, :value :all}
        one     (->> (gen/flip-flop fill (gen/repeat free))
                     (gen/stagger interval))
        major   (->> (gen/repeat {:type :info, :f :fill-disk-majority})
                     (gen/stagger (* 3 interval)))]
    {:generator       (cond (and (:disk-full faults) (:disk-full-majority faults)) (gen/any one major)
                            (:disk-full faults)          one
                            (:disk-full-majority faults) major)
     :final-generator (when needed? free)
     :nemesis         (disk-nemesis db)
     :perf            #{{:name  "disk"
                         :start #{:fill-disk}
                         :stop  #{:free-disk}
                         :fs    #{:fill-disk-majority}
                         :color "#C5A0E9"}}}))

;; A torn write

(defn torn-write-package
  "Once, half a minute or more into the run, a write of the log of the
  test's torn-write node is torn: every member started, then lazyfs mounted
  again with split_write on one of the node's next 5 to 40 log writes."
  [{:keys [faults db interval]}]
  (let [needed? (:torn-write faults)]
    {:generator (when needed?
                  [(gen/sleep (+ 30 (rand/long 30)))
                   (gen/once {:type :info, :f :tear-write})])
     :nemesis   (reify
                  n/Reflection
                  (fs [_] #{:tear-write})

                  n/Nemesis
                  (setup! [this test] this)

                  (invoke! [_ test op]
                    (let [node       (:torn-write-node test)
                          occurrence (+ 5 (rand/long 36))
                          ; Every member running first: the nemesis waits
                          ; here for the tear, and a member another fault
                          ; killed is started again by nothing else
                          ; meanwhile, so a group left without a majority
                          ; would commit nothing to write the log with.
                          _          (c/on-nodes test (fn [t n] (db/start-node! t db n false)))
                          _          (swap! (:state db) assoc-in [:impaired :down] #{})
                          fired      (get (c/on-nodes test [node]
                                                      (fn [t n] (db/tear-write! t db n occurrence)))
                                          node)]
                      (assoc op :value {:node node, :occurrence occurrence, :fired fired})))

                  (teardown! [_ test]))
     :perf      #{{:name  "torn write"
                   :fs    #{:tear-write}
                   :start #{}
                   :stop  #{}
                   :color "#E9A0D8"}}}))

;; The whole group restarted

(defn restart-nemesis
  [db]
  (reify
    n/Reflection
    (fs [_] #{:restart-cluster :rolling-restart})

    n/Nemesis
    (setup! [this test] this)

    (invoke! [_ test op]
      (case (:f op)
        :restart-cluster
        (let [stopped (c/on-nodes test (fn [_ _] (db/stop-node! db)))
              started (c/on-nodes test (fn [t node] (db/start-node! t db node false)))]
          (assoc op :value {:stopped stopped, :started started}))

        :rolling-restart
        (assoc op :value
               (reduce (fn [acc node]
                         (let [r (c/on-nodes test [node]
                                             (fn [t node]
                                               (db/stop-node! db)
                                               (db/start-node! t db node false)
                                               (meh (db/await-port! 60000))
                                               :restarted))]
                           (Thread/sleep 5000)
                           (merge acc r)))
                       {}
                       (:nodes test)))))

    (teardown! [_ test])))

(defn restart-package
  [{:keys [faults db interval]}]
  (let [needed? (or (:restart faults) (:restart-cluster faults))]
    {:generator (cond (:restart faults)
                      (->> (gen/mix [(gen/repeat {:type :info, :f :restart-cluster})
                                     (gen/repeat {:type :info, :f :rolling-restart})])
                           (gen/stagger (* 3 interval)))

                      (:restart-cluster faults)
                      (->> (gen/repeat {:type :info, :f :restart-cluster})
                           (gen/stagger 60)))
     :nemesis   (restart-nemesis db)
     :perf      #{{:name  "restart"
                   :fs    #{:restart-cluster :rolling-restart}
                   :start #{}
                   :stop  #{}
                   :color "#E9C3A0"}}}))

;; Members

(defn alter-members!
  "Runs ALTER DATABASE REPLICATION MEMBERS on the primary, the group's members
  from then on given as members, a map of node to number."
  [test members]
  (let [text (db/members-text members)]
    ; Run once: a statement that may have taken effect is never sent again.
    (tc/with-admin-conn
      test 20000 false
      (fn [conn]
        (tc/ddl! conn (str "ALTER DATABASE REPLICATION MEMBERS '" text "'"))
        text))))

(defn group-members
  "The members the primary says the group has: a map of node to number."
  [test]
  (tc/with-admin-conn
    test 20000
    (fn [conn]
      (->> (tc/query conn "SELECT MEMBER, ADDRESS FROM INFORMATION_SCHEMA.REPLICAS")
           (map (fn [[member address]]
                  [(first (str/split (str/trim (str address)) #":"))
                   (long member)]))
           (into (sorted-map))))))

(defn refresh-members!
  "Takes the members the primary tells over those the DB believes, if it can
  tell them."
  [test db]
  (try
    (let [members (group-members test)
          state   (:state db)]
      (swap! state (fn [s]
                     (let [gone (set/difference (set (keys (:members s)))
                                                (set (keys members)))]
                       (-> s
                           (assoc :members members)
                           (update :given into (vals members))
                           (update :next max (inc (reduce max 0 (vals members))))
                           (update :removed merge
                                   (select-keys (:members s) gone))
                           (update :removed #(apply dissoc % (keys members)))))))
      members)
    (catch Exception e
      (warn "Could not ask the primary for the group's members:" (.getMessage e))
      nil)))

(defn removed-answer
  "What a removed node answers a statement now: [:refused error] for the
  refusal of a removed member (SQLSTATE TBR04, or a backup's 25000, SQLCODE
  -917, RULES.md D3331), [:serving answer] for a result or any other
  failure, or [:unreachable error]."
  [test node]
  (try
    (let [conn (tc/open! (assoc test :connect-timeout 3 :socket-timeout 5000)
                         (tc/node-url test node))]
      (try (.setAutoCommit conn true)
           (tc/query conn "VALUES 1")
           [:serving :answered]
           (catch java.sql.SQLException e
             [(if (#{"TBR04" "25000"} (.getSQLState e)) :refused :serving) (tc/error-of :removed e)])
           (finally (tc/close! conn))))
    ; A removed member may refuse the login itself, as it refuses statements.
    (catch Exception e
      [(if (#{"TBR04" "25000"} (tc/sql-state e)) :refused :unreachable) (tc/error-of :removed e)])))

(defn removed-refuses?
  "Does a removed node refuse statements within 30 s, as a removed member
  serves nothing (see doc/operator/09-replication.md)? Returns :refused,
  :serving or :unreachable, and the last answer."
  [test node]
  (loop [i 0]
    (let [[r answer] (removed-answer test node)]
      (if (and (not= :refused r) (< i 30))
        (do (Thread/sleep 1000) (recur (inc i)))
        [r answer]))))

(defn wipe-node!
  "Stops a node and removes its directory, of no use to the group once it is
  removed."
  [test db node]
  (c/on-nodes test [node]
              (fn [_ _]
                (db/kill-node! db)
                ; The directory may be a lazyfs mount, which cannot be
                ; removed itself: its contents are.
                (c/su (c/exec :mkdir :-p db/data-dir)
                      (c/exec :find db/data-dir :-mindepth 1 :-delete))
                :wiped)))

(defn remove-member!
  [test db op]
  (let [state   @(:state db)
        members (:members state)]
    (if (<= (count members) 3)
      (assoc op :type :info, :value :too-few-members)
      (let [node     (or (:value op) (rand/nth (vec (keys members))))
            members' (dissoc members node)]
        (try
          (let [text (alter-members! test members')]
            (swap! (:state db) (fn [s]
                                 (-> s
                                     (assoc :members members')
                                     (assoc-in [:removed node] (get members node)))))
            (let [[served answer] (removed-refuses? test node)]
              (wipe-node! test db node)
              (assoc op :value {:removed node, :number (get members node)
                                :members text, :afterwards served
                                :answer answer})))
          (catch Exception e
            (let [now (refresh-members! test db)]
              (assoc op :value {:removed node, :error (.getMessage e)
                                :members-now now}))))))))

(defn add-member!
  [test db op]
  (let [state @(:state db)
        out   (remove (set (keys (:members state))) (:nodes test))]
    (if (empty? out)
      (assoc op :value :no-node-to-add)
      (let [node     (if (some #{(:value op)} out) (:value op) (rand/nth (vec out)))
            number   (:next state)
            members' (assoc (:members state) node number)]
        (try
          (let [text (alter-members! test members')]
            (swap! (:state db) (fn [s]
                                 (-> s
                                     (assoc :members members')
                                     (update :given conj number)
                                     (update :next inc)
                                     (update :removed dissoc node))))
            (wipe-node! test db node)
            ; A node is seeded only if its directory is not there yet.
            (when (and (:remove-dir? op) (not (:lazyfs db)))
              (c/on-nodes test [node] (fn [_ _] (c/su (c/exec :rm :-rf db/data-dir)))))
            (let [started (c/on-nodes test [node]
                                      (fn [t n] (db/start-node! t db n false)))]
              (assoc op :value {:added node, :number number, :members text
                                :started started})))
          (catch Exception e
            ; The statement may have taken effect. If the primary lists the
            ; node as a member now, start it, as a member that never runs
            ; would leave the group short of its majority.
            (wipe-node! test db node)
            (let [now     (refresh-members! test db)
                  started (when (contains? now node)
                            (c/on-nodes test [node]
                                        (fn [t n] (db/start-node! t db n false))))]
              (swap! (:state db) update :next max (inc number))
              (swap! (:state db) update :given conj number)
              (assoc op :value {:added node, :number number
                                :error (.getMessage e), :members-now now
                                :started started}))))))))

(defn reuse-number!
  "Tries to add a removed node back under the number it had: the group must
  refuse it, as a number is never given again."
  [test db op]
  (let [state @(:state db)
        [node number] (first (:removed state))]
    (if-not node
      (assoc op :value :nothing-removed)
      (let [members' (assoc (:members state) node number)]
        (try
          (alter-members! test members')
          (warn "ALTER DATABASE REPLICATION MEMBERS gave member number" number
                "again, to" node)
          (refresh-members! test db)
          (assoc op :value {:node node, :number number, :reused true})
          (catch Exception e
            (assoc op :value {:node node, :number number, :reused false
                              :refusal (tc/error-of :ddl e)})))))))

(defn member-nemesis
  [db]
  (reify
    n/Reflection
    (fs [_] #{:remove-member :add-member :reuse-member-number})

    n/Nemesis
    (setup! [this test] this)

    (invoke! [_ test op]
      (case (:f op)
        :remove-member       (remove-member! test db op)
        :add-member          (add-member! test db op)
        :reuse-member-number (reuse-number! test db op)))

    (teardown! [_ test])))

(defn member-package
  [{:keys [faults db interval]}]
  (let [needed? (:member faults)
        op      (fn [test _]
                  (let [s @(:state db)]
                    {:type  :info
                     :f     (cond (and (seq (:removed s)) (rand/bool 0.15))
                                  :reuse-member-number

                                  (and (< (count (:members s)) (count (:nodes test)))
                                       (or (<= (count (:members s)) 3)
                                           (rand/bool 0.5)))
                                  :add-member

                                  :else :remove-member)
                     :value nil}))]
    {:generator       (cond needed?
                            (gen/stagger (* 2 interval) op)

                            (:remove-first faults)
                            [(gen/sleep 10) {:type :info, :f :remove-member, :value nil}])
     :final-generator nil
     :nemesis         (member-nemesis db)
     :perf            #{{:name  "member"
                         :fs    #{:remove-member :add-member :reuse-member-number}
                         :start #{}
                         :stop  #{}
                         :color "#A0E9B4"}}}))

(defn- grudge-of
  "The grudge a start-partition op's completion records: a map of each node
  to the nodes it drops. One skipped cut nothing."
  [v]
  (let [g (if (and (vector? v) (map? (second v))) (second v) v)]
    (when (and (map? g) (not (:skipped g))) g)))

(defn add-grudge
  "The partition in force once h is cut while g is. A partition drops links
  and mends none, so one cut over another leaves every link either drops
  dropped until the network is healed."
  [g h]
  (if h
    (merge-with into (update-vals (or g {}) set) (update-vals h set))
    g))

(defn grudge-after
  "The partition in force after the nemesis op o completed, with g before it.
  A depose and a move that healed first heal the whole network too."
  [g o]
  (let [v (:value o)]
    (case (:f o)
      :start-partition (add-grudge g (grudge-of v))
      :stop-partition  (when (nil? v) g)
      :depose          (when-not (and (map? v) (:deposed v)) g)
      :readdress       (when-not (and (map? v) (:healed-first v)) g)
      g)))

(defn cut-off
  "Why node was cut off from a majority of nodes for the whole of op, the
  history's nemesis ops before it telling the partitions and pauses then in
  force, or nil. The nemesis runs one op at a time, so what was in force
  as op began held until it completed: a removal and the probe of what the
  removed member serves are one op."
  [history op node nodes]
  (let [begun (:index (or (h/invocation history op) op))
        [grudge paused]
        (reduce (fn [[g p] o]
                  (if (or (not= :nemesis (:process o)) (nil? (:value o)) (<= begun (:index o)))
                    [g p]
                    (case (:f o)
                      :pause           [g (into p (when (map? (:value o))
                                                    (keep (fn [[n r]] (when (= :paused r) n))
                                                          (:value o))))]
                      :resume          [g (apply disj p (when (map? (:value o)) (keys (:value o))))]
                      [(grudge-after g o) p])))
                [nil #{}]
                history)
        others  (remove #{node} nodes)
        reached (remove (fn [m] (or (contains? (get grudge node) m)
                                    (contains? (get grudge m) node)
                                    (contains? paused m)))
                        others)]
    (when (<= (* 2 (inc (count reached))) (count nodes))
      {:reaches (vec (sort reached)), :grudge grudge, :paused paused})))

(defn member-checker
  "Checks the membership ops: no member number was taken twice, and every
  removed member refused statements afterwards, but one the history shows
  cut off from a majority of the group, by a partition or pauses, from its
  removal until it was found serving, which cannot hear of its removal."
  []
  (reify checker/Checker
    (check [_ test history _]
      (let [ops     (filter #(and (= :nemesis (:process %))
                                  (#{:remove-member :add-member :reuse-member-number}
                                    (:f %))
                                  (= :info (:type %))
                                  (map? (:value %)))
                            history)
            done    (filter #(contains? (:value %) :afterwards) ops)
            reused  (filter #(true? (:reused (:value %))) ops)
            serving (filter #(= :serving (:afterwards (:value %))) done)
            judged  (map (fn [op]
                           (assoc op :cut-off (cut-off history op (:removed (:value op))
                                                       (:nodes test))))
                         serving)
            cut     (filter :cut-off judged)
            served  (remove :cut-off judged)]
        {:valid?          (and (empty? reused) (empty? served))
         :removed         (count done)
         :added           (count (filter #(and (= :add-member (:f %))
                                               (:started (:value %)))
                                         ops))
         :reuse-attempts  (count (filter #(= :reuse-member-number (:f %)) ops))
         :numbers-reused  (vec reused)
         :removed-serving (vec served)
         :removed-serving-cut-off (vec cut)}))))

;; A planned switchover

(defn switchover-sql
  [test number]
  (str/replace (:switchover-sql test) "{member}" (str number)))

(defn switchover!
  "Hands primacy to a backup drawn at random by --switchover-sql, run once on
  the primary, then waits up to 10 seconds for the backup to say it is
  primary, noting the views before and after."
  [test db g op]
  (if-let [why (gate/ask! g test)]
    (assoc op :value {:skipped why})
    (let [rs     (db/roles test db)
          before (some (fn [[n r]] (when (= "PRIMARY" (:role r)) [n r])) rs)
          backups (keep (fn [[n r]] (when (= "BACKUP" (:role r)) n)) rs)]
      (if (or (nil? before) (empty? backups))
        (assoc op :value :no-primary-or-backup)
        (let [named  (rand/nth (vec backups))
              number (db/member-number db named)
              r      (try (tc/with-admin-conn test 10000 false
                            (fn [c] (tc/ddl! c (switchover-sql test number)) :ok))
                          (catch Exception e (tc/error-of :switchover e)))
              deadline (+ (System/currentTimeMillis) 10000)
              after  (loop []
                       (let [x (db/node-role test named)]
                         (if (or (= "PRIMARY" (:role x))
                                 (< deadline (System/currentTimeMillis)))
                           x
                           (do (Thread/sleep 250) (recur)))))]
          (assoc op :value {:from (first before), :to named, :number number
                            :result r, :view-before (:view (second before))
                            :to-role (:role after), :view-after (:view after)}))))))

(defn switchover-package
  [{:keys [faults db interval] :as opts}]
  (let [g (gate/gate {:statements [(switchover-sql opts 1)]})]
    {:generator (when (:switchover faults)
                  (->> (gen/repeat {:type :info, :f :switchover})
                       (gen/stagger interval)))
     :nemesis   (reify
                  n/Reflection
                  (fs [_] #{:switchover})
                  n/Nemesis
                  (setup! [this test] this)
                  (invoke! [_ test op]
                    ; Asking the group whether it has the statement may
                    ; find no node to ask, under other faults.
                    (try (switchover! test db g op)
                         (catch Exception e
                           (assoc op :value {:error (tc/error-of :switchover e)}))))
                  (teardown! [_ test]))
     :perf      #{{:name  "switchover"
                   :fs    #{:switchover}
                   :start #{}
                   :stop  #{}
                   :color "#C8A0E9"}}}))

(defn switchover-checker
  "The switchovers: how many the group took, and those it took that did not
  leave the named member primary in a later view. A view's primary follows
  from its number, so one view change may skip numbers. The workload judges
  the reads across them."
  []
  (reify checker/Checker
    (check [_ test history _]
      (let [ops   (->> history
                       (filter #(and (= :nemesis (:process %)) (= :switchover (:f %))
                                     (map? (:value %)))))
            skip  (some (comp :skipped :value) ops)
            taken (filter #(= :ok (:result (:value %))) ops)
            off   (remove #(let [{:keys [to-role view-before view-after]} (:value %)]
                             (and (= "PRIMARY" to-role) view-before view-after
                                  (< view-before view-after)))
                          taken)]
        (cond-> {:valid?    true
                 :attempted (count ops)
                 :taken     (count taken)
                 :named-not-primary-after (vec (take 8 off))}
          skip (assoc :skipped skip))))))

;; A member seeded from a backup

(def seed-root "/var/lib/turborel-seed")

(defn seed-key
  "The REPLICATION key of --seed-setting."
  [test]
  (str/replace (:seed-setting test) #"(?i)^REPLICATION\." ""))

(defn copy-backup!
  "Copies the directory path from node from to node to, through the control
  node."
  [test from to path]
  (let [local (str (java.io.File/createTempFile "seed" ".tar.gz"))
        tar   "/tmp/jepsen-seed.tar.gz"]
    (c/on-nodes test [from]
                (fn [_ _] (c/su (c/exec :tar :czf tar :-C seed-root (last (str/split path #"/"))))
                  (c/download tar local)))
    (c/on-nodes test [to]
                (fn [_ _] (c/upload local tar)
                  (c/su (c/exec :mkdir :-p seed-root)
                        (c/exec :tar :xzf tar :-C seed-root))))
    (.delete (java.io.File. local))
    path))

(defn await-backup
  "The role node gives itself once it says BACKUP, or after two minutes."
  [test node]
  (let [deadline (+ (System/currentTimeMillis) 120000)]
    (loop []
      (let [r (db/node-role test node)]
        (if (or (= "BACKUP" (:role r)) (< deadline (System/currentTimeMillis)))
          (:role r)
          (do (Thread/sleep 1000) (recur)))))))

(defn seeded-events
  "How many `seeded` events node's log tells."
  [test node]
  (get (c/on-nodes test [node]
                   (fn [_ _]
                     (try (parse-long (str/trim (c/exec :grep :-c "\"change\":\"seeded\"" db/log-file)))
                          (catch Exception _ 0))))
       node))

(defn seed-member!
  "Removes a member if no node is out of the group, takes a backup of the
  primary, copies it to the node out, and adds that node again with
  --seed-setting naming the backup, so it starts from the backup and the
  archive and catches up from the group."
  [test db g op]
  (if-let [why (gate/ask! g test)]
    (assoc op :value {:skipped why})
    (let [out     #(remove (set (keys (:members @(:state db)))) (:nodes test))
          removed (when (empty? (out)) (remove-member! test db {:f :remove-member}))
          node    (first (out))
          p       (db/primary test db)]
      (if (or (nil? node) (nil? p))
        (assoc op :value {:no-node-or-primary true, :removed (:value removed)})
        (try
          (let [path (str seed-root "/b" (System/currentTimeMillis))]
            (tc/with-admin-conn test 120000 false
              (fn [c] (tc/ddl! c (str "BACKUP DATABASE TO 'dir:" path "'"))))
            (copy-backup! test p node path)
            (swap! (:state db) assoc-in [:extra-config node]
                   {(seed-key test) (str "\"" path "\"")})
            (let [added (add-member! test db {:f :add-member, :value node
                                               :remove-dir? true})]
              (swap! (:state db) update :extra-config dissoc node)
              (assoc op :value {:seeded node, :from p, :backup path
                                :removed (:value removed), :added (:value added)
                                :afterwards (when (:started (:value added))
                                              (await-backup test node))
                                :seeded-events (seeded-events test node)})))
          (catch Exception e
            (swap! (:state db) update :extra-config dissoc node)
            (assoc op :value {:seeded node, :error (.getMessage e)})))))))

(defn seed-package
  [{:keys [faults db interval seed-setting]}]
  (let [g (gate/gate {:settings [seed-setting]})]
    {:generator (when (:seed faults)
                  (->> (gen/repeat {:type :info, :f :seed-member})
                       (gen/stagger (* 3 interval))))
     :nemesis   (reify
                  n/Reflection
                  (fs [_] #{:seed-member})
                  n/Nemesis
                  (setup! [this test] this)
                  (invoke! [_ test op] (seed-member! test db g op))
                  (teardown! [_ test]))
     :perf      #{{:name  "seed"
                   :fs    #{:seed-member}
                   :start #{}
                   :stop  #{}
                   :color "#A0E9E0"}}}))

(defn seed-checker
  "Every member seeded from a backup, once started, said BACKUP within two
  minutes."
  []
  (reify checker/Checker
    (check [_ test history _]
      (let [ops    (filter #(and (= :nemesis (:process %)) (= :seed-member (:f %))
                                 (map? (:value %)))
                           history)
            skip   (some (comp :skipped :value) ops)
            seeded (filter #(:started (:added (:value %))) ops)
            stuck  (remove #(= "BACKUP" (:afterwards (:value %))) seeded)
            unseeded (filter #(zero? (or (:seeded-events (:value %)) 0)) seeded)]
        (cond-> {:valid?        (empty? stuck)
                 :attempted     (count ops)
                 :seeded        (count seeded)
                 :no-seeded-event (vec (take 8 unseeded))
                 :never-serving (vec (take 8 stuck))}
          skip (assoc :skipped skip))))))

;; A member at a new address

(def docker-network
  "The Docker network the nodes are on (docker/compose.yml)."
  "jepsen")

(defn- sh!
  [& args]
  (let [r (apply shell/sh args)]
    (when-not (zero? (:exit r))
      (throw (ex-info (str "failed: " (str/join " " args) ": " (:err r)) r)))
    (str/trim (:out r))))

(defn address
  [node]
  (sh! "docker" "inspect" "-f" "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}" node))

(def moved
  "How many times the readdress fault has moved a node, which numbers the
  next address it gives."
  (atom 0))

(defn move!
  "Moves node's container to a new address on the network, one of
  172.28.100.0/24 (docker/compose.yml), where Docker puts no node itself,
  and points the control node's /etc/hosts at it. Returns [old new]."
  [node]
  (let [old (address node)
        new (str "172.28.100." (+ 2 (mod (swap! moved inc) 250)))]
    (sh! "docker" "network" "disconnect" docker-network node)
    (sh! "docker" "network" "connect" "--ip" new docker-network node)
    (sh! "sudo" "sed" "-i" (str "s/^[0-9.]* " node "$/" new " " node "/") "/etc/hosts")
    [old (address node)]))

(defn member-joined?
  "Does the primary's REPLICAS show node's member linked and heard from
  within the last two seconds, or is node the primary itself, whose own
  row has no link?"
  [test db node]
  (try
    (tc/with-admin-conn test 5000
      (fn [c]
        (let [[self connected heard] (first (tc/query c (str "SELECT IS_SELF, IS_CONNECTED, LAST_HEARD_MS FROM"
                                                             " INFORMATION_SCHEMA.REPLICAS WHERE MEMBER = ?")
                                                      (int (db/member-number db node))))]
          (or (= "YES" (some-> self str str/trim))
              (and (= "YES" (some-> connected str str/trim))
                   (some? heard) (< (long heard) 2000))))))
    (catch Exception _ false)))

(defn readdress!
  "Starts every member, stops one drawn at random, moves it to a new
  address, starts it again, and waits up to two minutes for it to say it
  is a backup or primary and for the primary to hear it. A member that
  exits as it starts, as one whose files a fault damaged does, is counted
  down, so it is no part of the writable quorum the move needs. With no
  writable quorum, as faults in force leave none, it heals the pauses,
  the partition and the full disks, and settles a membership in doubt,
  first. The two minutes count from a moment a writable quorum exists,
  :quorum-since; if there is still none, it moves nothing and says why."
  [test db op]
  (let [node    (rand/nth (vec (keys (:members @(:state db)))))
        ; Every member running first: the nemesis waits here for the
        ; moved member, and a member another fault killed is started
        ; again by nothing else meanwhile, so a group left without a
        ; majority would have no primary for the member to rejoin.
        ms      (keys (:members @(:state db)))
        _       (c/on-nodes test ms (fn [t n] (db/start-node! t db n false)))
        ; A member that exits as it starts, as one refusing files a fault
        ; damaged does, stays down whatever starts it.
        _       (Thread/sleep 3000)
        exited  (set (keep (fn [[n up]] (when-not up n))
                           (c/on-nodes test ms (fn [_ _] (db/running?)))))
        _       (swap! (:state db) assoc-in [:impaired :down] exited)
        _       (refresh-joining! test db)
        ; With no writable quorum, as pauses, a partition, full disks or a
        ; member change in doubt leave none, those are healed first, so
        ; the move tests a member rejoining a group that can take it.
        ; The member moved is killed for the move, so the quorum must be
        ; one without it.
        moving  #(update % :down (fnil conj #{}) node)
        healed  (when-not (quorum-possible? (moving (impaired db)) (keys (:members @(:state db))))
                  (c/on-nodes test (fn [_ _] (db/signal! "CONT")))
                  (net/heal! (:net test) test)
                  (c/on-nodes test (fn [_ _] (free-disk!)))
                  (let [known (refresh-members! test db)]
                    (swap! (:state db) update :impaired
                           #(cond-> (assoc % :paused #{}, :grudge nil, :disk #{})
                              known (assoc :in-doubt #{}))))
                  true)
        st      (impaired db)
        primary (db/view-primary test db)
        seen    (atom nil)
        heard   (atom nil)]
    (if-not (quorum-possible? (moving st) (keys (:members @(:state db))))
      ; With no writable quorum, as faults the nemesis holds in force
      ; leave none, there is no group for a moved member to rejoin, and
      ; none comes back while this op holds the nemesis: no move.
      (assoc op :value {:node node, :skipped :no-writable-quorum, :impaired st})
      (do
        (c/on-nodes test [node] (fn [_ _] (db/kill-node! db)))
        (let [[old new] (move! node)
              started  (c/on-nodes test [node] (fn [t n] (db/start-node! t db n false)))
              t0       (System/currentTimeMillis)
              joined   (loop []
                         (let [r (db/node-role test node)]
                           (reset! seen r)
                           (cond (and (#{"BACKUP" "PRIMARY"} (:role r))
                                      (reset! heard (member-joined? test db node)))
                                 (- (System/currentTimeMillis) t0)

                                 (< (- (System/currentTimeMillis) t0) 120000)
                                 (do (Thread/sleep 1000) (recur))

                                 :else nil)))]
          (assoc op :value {:node node, :old old, :new new, :started started
                            :quorum-since t0, :healed-first (boolean healed)
                            :exited-on-start exited
                            :primary-before primary
                            ; The primary as the wait ends, which a group
                            ; with none as the move began has by then.
                            :primary-after (when-not joined (db/view-primary test db))
                            :last-role @seen
                            :last-heard-by-primary @heard
                            :rejoined-ms joined}))))))

(defrecord Preempt [due due-op gen]
  gen/Generator
  (op [this test ctx]
    (if (and due-op (<= due (:time ctx)))
      ; Due: due-op goes before anything gen has, as soon as the process
      ; that takes it is free. With gen/any it tied with gen's ops and lost
      ; at random, so a test could end without it.
      (let [[o _] (gen/op due-op test ctx)]
        (if (= :pending o)
          [:pending this]
          [o (Preempt. due nil gen)]))
      (if-let [[o gen'] (gen/op gen test ctx)]
        [o (Preempt. due due-op gen')]
        (when due-op [:pending this]))))
  (update [this test ctx event]
    (Preempt. due due-op (gen/update gen test ctx event))))

(defn at-time
  "gen, with op given once secs into the test, before anything gen has
  then."
  [gen secs op]
  (Preempt. (util/secs->nanos secs) op gen))

(def readdress-at
  "Seconds into a test with the readdress fault at which one move is made
  whatever the random mix of faults draws, so every such test moves a
  member."
  60)

(defn readdress-package
  [{:keys [faults db interval]}]
  {:generator (when (:readdress faults)
                (->> (gen/repeat {:type :info, :f :readdress})
                     (gen/stagger (* 2 interval))))
   :nemesis   (reify
                n/Reflection
                (fs [_] #{:readdress})
                n/Nemesis
                (setup! [this test] this)
                (invoke! [_ test op] (readdress! test db op))
                (teardown! [_ test]))
   :perf      #{{:name  "readdress"
                 :fs    #{:readdress}
                 :start #{}
                 :stop  #{}
                 :color "#E9E0A0"}}})

(defn from-primary
  "Why node was cut off from primary by the partition in force when op
  began, which held until it completed, or nil. primary is one node or a
  collection of them, the primary before the move and the one as its wait
  ended, and a partition from any of them counts."
  [history op node primary]
  (if (coll? primary)
    (some #(from-primary history op node %) (distinct (remove nil? primary)))
  (when (and primary (not= node primary))
    (let [begun  (:index (or (h/invocation history op) op))
          grudge (reduce (fn [g o]
                           (if (or (not= :nemesis (:process o)) (nil? (:value o))
                                   (<= begun (:index o)))
                             g
                             (grudge-after g o)))
                         nil history)]
      (when (or (contains? (get grudge node) primary)
                (contains? (get grudge primary) node))
        {:partitioned-from primary, :grudge grudge})))))

(defn damaged
  "Why node could not come back whatever its address, as the history's
  nemesis ops before op tell, or nil: its data file system filled and not
  freed since, or its files corrupted, which an open refuses."
  [history op node]
  (let [begun (:index (or (h/invocation history op) op))
        ops   (filter #(and (= :nemesis (:process %)) (map? (:value %)) (< (:index %) begun))
                      history)
        full  (reduce (fn [full o]
                        (case (:f o)
                          (:fill-disk :fill-disk-majority) (if (contains? (:value o) node) true full)
                          :free-disk                       false
                          full))
                      false ops)
        hurt  (some #(and (#{:bitflip :truncate} (:f %)) (contains? (:value %) node)) ops)]
    (cond full {:disk-full node}
          hurt {:files-corrupted node})))

(defn readdress-checker
  "At least one member was moved, and every member moved to a new address
  rejoined the group within two minutes, but one the history shows cut off for the whole of its move,
  by a partition or pauses, from a majority, or by a partition from the
  primary it had before the move or the one as its wait ended, whose log
  it cannot fetch while the rest still follow that primary; or one whose disk a fault filled, or
  whose files a fault corrupted, which no address helps."
  []
  (reify checker/Checker
    (check [_ test history _]
      (let [ops   (filter #(and (= :nemesis (:process %)) (= :readdress (:f %))
                                (map? (:value %)) (not (:skipped (:value %))))
                          history)
            skipped (filter #(and (= :nemesis (:process %)) (= :readdress (:f %))
                                  (:skipped (:value %)))
                            history)
            moved (filter #(not= (:old (:value %)) (:new (:value %))) ops)
            lost  (->> (remove #(:rejoined-ms (:value %)) ops)
                       (map #(assoc % :cut-off
                                    (or (cut-off history % (:node (:value %)) (:nodes test))
                                        (from-primary history % (:node (:value %))
                                                      [(:primary-before (:value %))
                                                       (:primary-after (:value %))])
                                        (damaged history % (:node (:value %)))))))]
        ; A run whose moves were all skipped tested nothing.
        {:valid?          (and (pos? (count ops)) (empty? (remove :cut-off lost)))
         :moves           (count ops)
         :new-addresses   (count moved)
         :rejoined-ms     (mapv (comp :rejoined-ms :value) ops)
         :never-rejoined  (vec (take 8 (remove :cut-off lost)))
         :never-rejoined-cut-off (vec (take 8 (filter :cut-off lost)))
         :moves-skipped-no-quorum (count skipped)}))))

;; A slow majority

(defn slow-majority-package
  "200 ms ±100 ms of delay on a majority's packets, begun 5 s in and kept
  until the final heal, by jepsen.nemesis.combined's packet nemesis."
  [{:keys [faults db]}]
  (when (:slow-majority faults)
    (assoc (nc/packet-package {:db db, :faults #{:packet}
                               :packet {:targets [:majority]
                                        :behaviors [{:delay {:time :200ms, :jitter :100ms}}]}})
           :generator [(gen/sleep 5)
                       {:type :info, :f :start-packet
                        :value [:majority {:delay {:time :200ms, :jitter :100ms}}]}])))

;; Watching the group

(defn replicas-of
  "The rows of INFORMATION_SCHEMA.REPLICAS node reports, or why it could not."
  [test node]
  (try
    (let [conn (tc/open! (assoc test :connect-timeout 2 :socket-timeout 3000)
                         (tc/node-url test node))]
      (try (.setAutoCommit conn true)
           (tc/query conn (str "SELECT MEMBER, IS_SELF, ROLE, EPOCH, VIEW_NUMBER, IS_CONNECTED, LAST_HEARD_MS"
                               " FROM INFORMATION_SCHEMA.REPLICAS ORDER BY MEMBER"))
           (finally (tc/close! conn))))
    (catch Exception e (:msg (tc/error-of :replicas e)))))

(defn watch-package
  [{:keys [faults]}]
  {:generator (when (:watch-replicas faults)
                (->> (gen/repeat {:type :info, :f :replicas})
                     (gen/stagger 5)))
   :nemesis   (reify
                n/Reflection
                (fs [_] #{:replicas})
                n/Nemesis
                (setup! [this test] this)
                (invoke! [_ test op]
                  (let [nodes (:nodes test)
                        fs    (into {} (map (fn [n] [n (future (replicas-of test n))]) nodes))]
                    (assoc op :value (into (sorted-map)
                                           (map (fn [[n f]] [n (deref f 6000 :no-answer)]) fs)))))
                (teardown! [_ test]))
   :perf      #{{:name  "replicas"
                 :fs    #{:replicas}
                 :start #{}
                 :stop  #{}
                 :color "#DDDDDD"}}})

;; A writable quorum kept

(defn quorum-possible?
  "Can members still form a writable quorum, given st: a map of :disk, the
  nodes whose disk a fault filled; :down and :paused; :grudge, the
  partition in force (a node to the nodes it drops); :in-doubt, nodes
  whose membership a member change left unknown, counted as members that
  cannot be relied on to write; and :joining, members added that have not
  yet said they are a backup or primary, which hold no state to vote with
  until they fetch it? A quorum is a majority of the members and those in
  doubt, each linked to every other directly, none of them impaired. A
  chain of links is not enough. A primary must hear each member of its
  quorum, and each member must hear enough others to change views, so a
  group whose healthy members only reach one another through a third can
  elect no primary."
  [st members]
  (let [all     (distinct (concat members (:in-doubt st)))
        q       (inc (quot (count all) 2))
        bad     (into (set (:in-doubt st))
                      (concat (:disk st) (:down st) (:paused st) (:joining st)))
        ok      (remove bad members)
        g       (:grudge st)
        linked? (fn [a b] (not (or (contains? (get g a) b) (contains? (get g b) a))))
        ;; Grows a set of members linked pairwise, from those after each
        ;; chosen one that it links to, until it holds a quorum.
        clique? (fn clique? [n cands]
                  (or (zero? n)
                      (some (fn [[i c]]
                              (clique? (dec n) (filter #(linked? c %) (drop (inc i) cands))))
                            (map-indexed vector cands))))]
    (boolean (clique? q (vec ok)))))

(defn kept-targets
  "Of targets, those a fault may impair, taken in order, so a writable
  quorum of members stays possible: each is added to the impairment key k
  of st, with those taken before it, only while one does."
  [st members k targets]
  (first (reduce (fn [[taken st] t]
                   (let [st' (update st k (fnil conj #{}) t)]
                     (if (quorum-possible? st' members)
                       [(conj taken t) st']
                       [taken st])))
                 [[] st]
                 targets)))

(defn refresh-joining!
  "Takes out of the members joining those that now say they are a backup
  or primary."
  [test db]
  (when-let [js (seq (:joining (:impaired @(:state db))))]
    (let [joined (set (filter #(#{"BACKUP" "PRIMARY"} (:role (db/node-role test %))) js))]
      (swap! (:state db) update-in [:impaired :joining] #(apply disj (set %) joined)))))

(defn impaired
  "The impairment state the guard keeps, in db's state."
  [db]
  (merge {:disk #{}, :down #{}, :paused #{}, :grudge nil, :in-doubt #{}, :joining #{}}
         (:impaired @(:state db))))

(defn note!
  "Updates the impairment state from a completed nemesis op."
  [db op]
  (let [v (:value op)
        hit (fn [ks] (when (map? v) (set (keep (fn [[n r]] (when (ks r) n)) v))))]
    (swap! (:state db) update :impaired
           (fn [st]
             (let [st (merge {:disk #{}, :down #{}, :paused #{}, :grudge nil, :in-doubt #{}, :joining #{}} st)]
               (case (:f op)
                 :fill-disk          (update st :disk into (when (map? v) (keys v)))
                 :fill-disk-majority (update st :disk into (when (map? v) (keys v)))
                 :free-disk          (assoc st :disk #{})
                 :kill               (update st :down into (hit #{:killed}))
                 :start              (update st :down #(apply disj % (hit #{:started :already-running})))
                 :restart-cluster    (assoc st :down #{})
                 :pause              (update st :paused into (hit #{:paused}))
                 :resume             (update st :paused #(apply disj % (hit #{:resumed})))
                 (:start-partition :depose)
                 (update st :grudge grudge-after op)
                 :stop-partition     (assoc st :grudge nil)
                 (:remove-member :add-member)
                 (let [n (or (:removed v) (:added v))]
                   (cond (and (map? v) (:error v)) (update st :in-doubt conj n)
                         (and (map? v) (:added v))  (-> st (update :in-doubt disj n)
                                                        (update :joining conj n))
                         :else                       (-> st (update :in-doubt disj n)
                                                         (update :joining disj n))))
                 st))))))

(defn file-fault-skip
  "The skip a file fault that threw e is recorded as, or nil when e is not
  one of finding no file to damage. A node removed from the group has its
  data directory taken away, and one added again has none until it has
  fetched its state, so a fault aimed at either finds nothing there."
  [members ^Throwable e]
  (let [msg (str (.getMessage e))]
    (when (re-find #"(?i)no such file or directory" msg)
      (let [node (second (re-find #"on node (\S+?):" msg))]
        {:skipped (if (and node (not (contains? members node))) :removed :rebuilding)
         :node    node
         :error   (first (str/split-lines msg))}))))

(defn guard
  "Wraps nemesis so the faults it injects never by design leave fewer
  writable members than a quorum. A disk fill takes only targets that
  leave one, and while a disk is full a kill, pause or partition does too,
  or is skipped. fill-disk-majority, which fills a majority by design, is
  let be only in a test whose faults are it alone. Neither fill runs on
  lazyfs: its fsync writes its cache back without checking the writes and
  reports success, so on a full disk it drops data it says is durable,
  which no system survives. A file fault that
  finds no file to damage is skipped: as :removed on a node no longer a
  member, as :rebuilding on one whose data directory is being made again.
  Every completed op updates the state the guard keeps."
  [nem db faults]
  (let [members (fn [] (keys (:members @(:state db))))]
    (reify
      n/Reflection
      (fs [_] (n/fs nem))

      n/Nemesis
      (setup! [this test] (n/setup! nem test) this)

      (invoke! [_ test op]
        (let [_   (refresh-joining! test db)
              st  (impaired db)
              ms  (members)
              op' (case (:f op)
                    :fill-disk
                    (if (:lazyfs db)
                      (assoc op ::skip :lazyfs)
                      (let [ts (kept-targets st ms :disk (nc/db-nodes test db (:value op)))]
                        (if (seq ts) (assoc op :value (vec ts)) (assoc op ::skip :no-writable-quorum))))

                    :fill-disk-majority
                    (cond (:lazyfs db) (assoc op ::skip :lazyfs)
                          (every? #{:disk-full-majority :watch-replicas} faults) op
                          :else (assoc op ::skip :no-writable-quorum))

                    (:kill :pause)
                    (if (empty? (:disk st))
                      op
                      (let [k  (if (= :kill (:f op)) :down :paused)
                            ts (kept-targets st ms k (nc/db-nodes test db (:value op)))]
                        (if (seq ts) (assoc op :value (vec ts)) (assoc op ::skip :no-writable-quorum))))

                    :start-partition
                    (if (empty? (:disk st))
                      op
                      (let [g (add-grudge (:grudge st)
                                          (nc/grudge test db (:value op)))]
                        (if (quorum-possible? (assoc st :grudge g) ms)
                          (assoc op :value g)
                          (assoc op ::skip :no-writable-quorum))))

                    op)]
          (if-let [why (::skip op')]
            (assoc op :value {:skipped why, :impaired st})
            (let [done (if (#{:bitflip :truncate :tear-write} (:f op'))
                         (try (n/invoke! nem test op')
                              (catch Exception e
                                (if-let [skip (file-fault-skip (set (members)) e)]
                                  (assoc op' :value skip)
                                  (throw e))))
                         (n/invoke! nem test op'))]
              (note! db done)
              done))))

      (teardown! [_ test] (n/teardown! nem test)))))

(defn faults-checker
  "The nemesis ops the faults performed and those they skipped, by kind,
  so a run shows its faults ran. It judges nothing."
  []
  (reify checker/Checker
    (check [_ test history _]
      (let [ops (filter #(and (= :nemesis (:process %)) (some? (:value %))
                              (not= :replicas (:f %)))
                        history)
            skipped? #(and (map? (:value %)) (:skipped (:value %)))]
        {:valid?    true
         :performed (into (sorted-map) (frequencies (map :f (remove skipped? ops))))
         :skipped   (into (sorted-map) (frequencies (map :f (filter skipped? ops))))}))))

;; Composition

(defn final-start
  "Starts every member that is not running, as the last thing the nemesis does."
  [db]
  {:type :info, :f :start, :value :all})

(defn package
  "The nemesis package for the test's faults."
  [opts]
  (let [faults   (:faults opts)
        interval (:interval opts nc/default-interval)
        db       (:db opts)
        kill     (cond-> []
                   (:kill faults)         (into [:one :primaries :majority :all])
                   (:kill-primary faults) (conj :primaries)
                   (:kill-all faults)     (conj :all)
                   (:lazyfs faults)       (into [:one :majority :all]))
        pause    (cond-> []
                   (:pause faults)         (into [:one :primaries :majority])
                   (:pause-primary faults) (conj :primaries))
        copts    {:db       db
                  :interval interval
                  :faults   (cond-> #{}
                              (seq kill)               (conj :kill)
                              (seq pause)              (conj :pause)
                              (:clock faults)          (conj :clock)
                              (:packet faults)         (conj :packet)
                              (:file-corruption faults) (conj :file-corruption))
                  :kill     {:targets (vec (distinct kill))}
                  :pause    {:targets (vec (distinct pause))}
                  :packet   {:targets   [:one :majority :all]
                             :behaviors [{:delay {}}
                                         {:delay {:time :200ms :jitter :100ms}}
                                         {:loss {}}
                                         {:duplicate {}}
                                         {:reorder {}}
                                         {:delay {} :loss {:percent :5%}
                                          :duplicate {:percent :5%}}]}
                  :clock    {:targets [:one :minority :all]}
                  :file-corruption
                  {:targets     [:one]
                   :corruptions [{:type :bitflip
                                  :file db/data-dir
                                  :probability {:distribution :one-of
                                                :values [1e-3 1e-4 1e-5]}}
                                 {:type :truncate
                                  :file (str db/data-dir "/log")
                                  :drop {:distribution :geometric :p 1e-3}}]}}
        sopts    {:db db, :interval interval, :faults faults
                  :switchover-sql (:switchover-sql opts)
                  :seed-setting   (:seed-setting opts)}
        packages (concat
                   [(partition-package sopts)
                    (depose-package sopts)
                    (disk-package sopts)
                    (restart-package sopts)
                    (torn-write-package sopts)
                    (member-package sopts)
                    (switchover-package sopts)
                    (readdress-package sopts)
                    (slow-majority-package sopts)
                    (watch-package sopts)
                    (seed-package sopts)]
                   [(nc/packet-package copts)
                    (nc/file-corruption-package copts)
                    (nc/clock-package copts)
                    (nc/db-package copts)])
        packages (filter :generator packages)
        ; db-package answers start, kill, pause and resume; the final
        ; generator starts every member whatever the faults are.
        packages (if (or (seq kill) (seq pause))
                   packages
                   (conj (vec packages)
                         (assoc (nc/db-package (assoc copts :faults #{}))
                                :generator nil)))
        pkg      (nc/compose-packages packages)]
    (-> pkg
        (update :nemesis guard db faults)
        (cond-> (:readdress faults)
          (update :generator at-time readdress-at {:type :info, :f :readdress}))
        (update :final-generator
                (fn [fg] (concat (if (sequential? fg) fg [fg])
                                 [(final-start db)]))))))
