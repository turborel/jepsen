(ns jepsen.turborel.nemesis
  "The faults the suite injects, as jepsen.nemesis.combined packages: those
  combined has (process kills and pauses, clocks, packets, file corruption),
  and the suite's own: partitions of more shapes, flapping partitions, a full
  disk, a restart of the whole group, and changes of the group's members by
  ALTER DATABASE REPLICATION MEMBERS (doc/operator/09-replication.md).

  Faults are named by --nemesis, comma-separated; see `fault-names` and the
  sets `standard` and `all`."
  (:require [clojure.set :as set]
            [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
            [jepsen [checker :as checker]
                    [control :as c]
                    [db :as jdb]
                    [generator :as gen]
                    [nemesis :as n]
                    [net :as net]
                    [random :as rand]
                    [util :as util :refer [meh]]]
            [jepsen.control.util :as cu]
            [jepsen.nemesis.combined :as nc]
            [jepsen.turborel [db :as db]
                             [client :as tc]]))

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
    :restart})          ; the whole group stopped by SIGTERM and started, or restarted node by node

(def standard
  "The standard faults."
  #{:partition :kill :pause})

(def all
  "Every fault."
  fault-names)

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
  test's torn-write node is torn: lazyfs mounted again with split_write on
  one of its next 20 to 200 log writes."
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
                          occurrence (+ 20 (rand/long 180))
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
  (let [needed? (:restart faults)]
    {:generator (when needed?
                  (->> (gen/mix [(gen/repeat {:type :info, :f :restart-cluster})
                                 (gen/repeat {:type :info, :f :rolling-restart})])
                       (gen/stagger (* 3 interval))))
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

(defn removed-refuses?
  "Does a removed node refuse statements within 30 s, as a removed member
  serves nothing (see doc/operator/09-replication.md)? Returns :refused, :serving
  or :unreachable."
  [test node]
  (loop [i 0]
    (let [r (try
              (let [conn (tc/open! (assoc test :connect-timeout 3 :socket-timeout 5000)
                                    (tc/node-url test node))]
                (try (.setAutoCommit conn true)
                     (tc/query conn "VALUES 1")
                     :serving
                     (catch java.sql.SQLException e
                       (if (= "25000" (.getSQLState e)) :refused :serving))
                     (finally (tc/close! conn))))
              (catch Exception _ :unreachable))]
      (if (and (not= :refused r) (< i 30))
        (do (Thread/sleep 1000) (recur (inc i)))
        r))))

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
            (let [served (removed-refuses? test node)]
              (wipe-node! test db node)
              (assoc op :value {:removed node, :number (get members node)
                                :members text, :afterwards served})))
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
      (let [node     (rand/nth (vec out))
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
    {:generator       (when needed? (gen/stagger (* 2 interval) op))
     :final-generator nil
     :nemesis         (member-nemesis db)
     :perf            #{{:name  "member"
                         :fs    #{:remove-member :add-member :reuse-member-number}
                         :start #{}
                         :stop  #{}
                         :color "#A0E9B4"}}}))

(defn member-checker
  "Checks the membership ops: no member number was taken twice, and every
  removed member refused statements afterwards."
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
            serving (filter #(= :serving (:afterwards (:value %))) done)]
        {:valid?          (and (empty? reused) (empty? serving))
         :removed         (count done)
         :added           (count (filter #(and (= :add-member (:f %))
                                               (:started (:value %)))
                                         ops))
         :reuse-attempts  (count (filter #(= :reuse-member-number (:f %)) ops))
         :numbers-reused  (vec reused)
         :removed-serving (vec serving)}))))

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
        sopts    {:db db, :interval interval, :faults faults}
        packages (concat
                   [(partition-package sopts)
                    (depose-package sopts)
                    (disk-package sopts)
                    (restart-package sopts)
                    (torn-write-package sopts)
                    (member-package sopts)]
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
    (update pkg :final-generator
            (fn [fg] (concat (if (sequential? fg) fg [fg])
                             [(final-start db)])))))
