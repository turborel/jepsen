(ns jepsen.turborel
  "The command line, and the test a workload and a set of faults make.

      lein run test --workload append --nemesis partition,kill \\
          --binary bin/turboreld --time-limit 300

  See README.md for every option."
  (:gen-class)
  (:require [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
            [jepsen [checker :as checker]
                    [cli :as cli]
                    [generator :as gen]
                    [history :as h]
                    [net :as net]
                    [random :as rand]
                    [store :as store]
                    [tests :as tests]]
            [jepsen.checker.timeline :as timeline]
            [jepsen.os.debian :as debian]
            [jepsen.turborel [db :as db]
                             [isolation :as isolation]
                             [nemesis :as nemesis]
                             [verdict :as verdict]]
            [jepsen.turborel.workload [append :as append]
                                      [bank :as bank]
                                      [close :as close]
                                      [counter :as counter]
                                      [databases :as databases]
                                      [dirty :as dirty]
                                      [g2 :as g2]
                                      [ids :as ids]
                                      [internal :as internal]
                                      [long-fork :as long-fork]
                                      [monotonic :as monotonic]
                                      [read-only :as read-only]
                                      [register :as register]
                                      [replica-reads :as replica-reads]
                                      [restore :as restore]
                                      [set :as set-workload]
                                      [spread :as spread]
                                      [statement-snapshot :as statement-snapshot]
                                      [storage-limit :as storage-limit]
                                      [users :as users]
                                      [wr :as wr]])
  (:import (java.nio.file Files)
           (java.nio.file.attribute FileAttribute)))

(def workloads
  "Every workload, by name, each a function of the options to a map of
  :client, :generator, :checker, and optionally :final-generator and
  :wrap-generator."
  {:append        append/workload
   :wr            wr/workload
   :bank          bank/workload
   :register      register/workload
   :set           set-workload/workload
   :set-full      set-workload/full-workload
   :counter       counter/workload
   :long-fork     long-fork/workload
   :monotonic     monotonic/workload
   :g2            g2/workload
   :dirty         dirty/workload
   :ids           ids/workload
   :internal      internal/workload
   :replica-reads replica-reads/workload
   :users         users/workload
   :close         close/workload
   :statement-snapshot statement-snapshot/workload
   ; Of features the server may not have yet: each is skipped without them.
   :spread        spread/workload
   :read-only     read-only/workload
   :storage-limit storage-limit/workload
   :databases     databases/workload
   :restore       restore/workload})

(def workload-keys
  "The keys of a workload map that are not test keys."
  [:client :generator :final-generator :wrap-generator :checker])

(def default-workload :append)

(defn informational
  "A checker whose result is kept, but which never makes the test invalid:
  for what describes a run rather than judging it."
  [c]
  (reify checker/Checker
    (check [_ test history opts]
      (assoc (checker/check c test history opts) :valid? true))))

(defn recovery-checker
  "Liveness once every fault is healed: the workload's final operations
  must complete. Counts the client ops after the nemesis's last op, the
  final start of every member; with none :ok among them, the group did not
  recover within --recovery-time and --final-time-limit."
  []
  (reify checker/Checker
    (check [_ test history _]
      (let [last-nemesis (->> history
                              (filter #(= :nemesis (:process %)))
                              last
                              :index)
            after        (->> (h/client-ops history)
                              (filter #(and last-nemesis (< last-nemesis (:index %))))
                              (remove #(= :invoke (:type %))))
            oks          (filter #(= :ok (:type %)) after)]
        {:valid?      (boolean (seq oks))
         :final-ops   (count after)
         :final-ok    (count oks)
         :final-types (frequencies (map :type after))}))))

(defn clock-checker
  "Whether each node's turboreld ran on the clock the test gave it: the
  offset of the time it stamped its listening event with from the node's
  real time, measured as it started, against the offset --faketime gave it.
  The measurement lags the event by the time the test took to see the port
  open, so 5 s either way is allowed. Writes clock-check.edn to the store."
  []
  (reify checker/Checker
    (check [_ test history _]
      (let [m    @(:clock-check (:db test))
            bad  (into (sorted-map)
                       (keep (fn [[node {:keys [measured-offset-ms expected-offset-ms] :as c}]]
                               (when (or (nil? measured-offset-ms)
                                         (< 5000 (Math/abs (- (long measured-offset-ms)
                                                              (long expected-offset-ms)))))
                                 [node c])))
                       m)
            r    {:valid?   (and (= (count m) (count (:nodes test))) (empty? bad))
                  :faketime (:faketime test)
                  :nodes    (into (sorted-map) m)
                  :off      bad}]
        (spit (store/path! test "clock-check.edn") (pr-str r))
        r))))

(defn last-start-failure
  "Of the lines of a node's stdout.log, the line telling why turboreld
  could not open at the last start, or nil if that start did not fail so."
  [lines]
  (let [after (->> lines
                   (reverse)
                   (take-while #(not (str/includes? % "Jepsen starting")))
                   (reverse))]
    (first (filter #(str/includes? % "cannot open") after))))

(defn opens-checker
  "Every node opens at the last start, its directory refused by no opening,
  but a node whose files a file fault damaged on purpose, which an open
  rightly refuses. Read from each node's stdout.log in the store."
  []
  (reify checker/Checker
    (check [_ test history _]
      (let [damaged (->> history
                         (filter #(and (= :nemesis (:process %))
                                       (#{:bitflip :truncate :tear-write} (:f %))
                                       (map? (:value %))))
                         (mapcat (fn [op] (if (= :tear-write (:f op))
                                            [(:node (:value op))]
                                            (keys (:value op)))))
                         ;; A fault's value may hold keyword keys beside the
                         ;; nodes it names, which no node's name matches.
                         (filter string?)
                         set)
            refused (into (sorted-map)
                          (keep (fn [node]
                                  (let [f (store/path test node "stdout.log")]
                                    (when (.exists ^java.io.File f)
                                      (when-let [why (last-start-failure
                                                       (str/split-lines (slurp f)))]
                                        [node why]))))
                                (:nodes test)))
            excused (select-keys refused damaged)
            bad     (apply dissoc refused (keys excused))]
        {:valid?          (empty? bad)
         :refused         bad
         :refused-damaged excused}))))

(defn torn-write-checker
  "Whether the torn write happened: the nemesis's :tear-write saw the torn
  write crash lazyfs. Unknown if it never did, as the run then tested nothing
  of it; but with faults beside kills, which may keep the node from writing
  its log for the minute the nemesis waits, it is reported, not judged."
  []
  (reify checker/Checker
    (check [_ test history _]
      (let [tears  (filter #(and (= :tear-write (:f %)) (map? (:value %))) history)
            fired  (filter (comp :fired :value) tears)
            alone? (every? #{:torn-write :kill :kill-primary :kill-all :lazyfs} (:faults test))]
        {:valid? (cond (seq fired) true
                       alone?      :unknown
                       :else       true)
         :fired  (boolean (seq fired))
         :tears  (mapv :value tears)}))))

(defn generator
  "The test's generator: the workload's operations under the nemesis for the
  time limit; then every fault healed, a pause for the group to recover, and
  the workload's final operations, if it has any."
  [opts workload pkg]
  (let [main  (->> (:generator workload)
                   (gen/stagger (/ (:rate opts)))
                   (gen/nemesis (:generator pkg))
                   (gen/time-limit (:time-limit opts)))
        final (when-let [fg (:final-generator workload)]
                [(gen/log "Final operations")
                 (->> fg
                      (gen/time-limit (:final-time-limit opts))
                      gen/clients)])
        g     (apply gen/phases
                     main
                     (gen/log "Healing every fault")
                     (gen/nemesis (:final-generator pkg))
                     (gen/log "Waiting for the group to recover")
                     (gen/sleep (:recovery-time opts))
                     final)]
    ((or (:wrap-generator workload) identity) g)))

(defn temp-dir
  [prefix]
  (str (Files/createTempDirectory prefix (make-array FileAttribute 0))))

(defn turborel-test
  "A test map from the command line's options."
  [opts]
  (let [workload-name (:workload opts)
        faults        (:faults opts)
        cert-dir      (or (:cert-dir opts) (temp-dir "turborel-certs"))
        ; Jepsen seeds jepsen.random with :seed; one is always chosen here,
        ; so it is kept in the store and a run can be replayed by --seed.
        seed          (or (:seed opts) (System/currentTimeMillis))
        _             (info "Seed:" seed)
        clock?        (contains? faults :clock)
        torn?         (contains? faults :torn-write)
        opts          (assoc opts
                             ; In containers every node shares one kernel
                             ; clock: the clock fault gives each node a
                             ; clock of its own by libfaketime too, unless
                             ; --faketime says otherwise.
                             :faketime (or (:faketime opts) (when clock? 1.5))
                             :torn-write torn?
                             :torn-write-node (when torn? (rand/nth (vec (:nodes opts))))
                             :seed     seed
                             :tick-ms  (or (:tick-ms opts)
                                           (if (some #{:packet :slow-majority} faults) 500 100))
                             :cert-dir cert-dir
                             :ca-file  (str cert-dir "/ca.pem")
                             :lazyfs   (or (:lazyfs opts) (contains? faults :lazyfs) torn?)
                             :disk-full (or (contains? faults :disk-full)
                                            (contains? faults :disk-full-majority)))
        db            (db/db opts)
        workload      ((workloads workload-name) opts)
        pkg           (nemesis/package {:db       db
                                        :faults   faults
                                        :interval (:nemesis-interval opts)
                                        :switchover-sql (:switchover-sql opts)
                                        :seed-setting   (:seed-setting opts)})]
    (merge tests/noop-test
           opts
           ; Keys a workload gives the test, as bank's :accounts.
           (apply dissoc workload workload-keys)
           {:name      (str "turborel " (name workload-name) " "
                            (name (:isolation opts :serializable)) " "
                            ; The store names a directory by the test's
                            ; name, which every fault's name would make too
                            ; long for a file system.
                            (cond (= faults nemesis/all) "all"
                                  (seq faults) (str/join "," (map name (sort faults)))
                                  :else "none")
                            (when (= :pinned (:routing opts)) " pinned"))
            :os        debian/os
            :db        db
            :net       net/iptables
            :client    (:client workload)
            :nemesis   (:nemesis pkg)
            :generator (generator opts workload pkg)
            :pure-generators true
            :checker   (verdict/checker
                         (checker/compose
                         (cond-> {:workload   (:checker workload)
                                  :perf       (checker/perf {:nemeses (:perf pkg)})
                                  :clock      (checker/clock-plot)
                                  :stats      (informational (checker/stats))
                                  :exceptions (checker/unhandled-exceptions)
                                  :panics     (checker/log-file-pattern
                                                #"panicked at|RUST_BACKTRACE"
                                                "stdout.log")
                                  :opens      (opens-checker)}
                           (seq faults)
                           (assoc :faults (nemesis/faults-checker))

                           (contains? faults :member)
                           (assoc :members (nemesis/member-checker))

                           (contains? faults :switchover)
                           (assoc :switchover (nemesis/switchover-checker))

                           (contains? faults :seed)
                           (assoc :seed (nemesis/seed-checker))

                           (contains? faults :readdress)
                           (assoc :readdress (nemesis/readdress-checker))

                           (:faketime opts)
                           (assoc :clock-skew (clock-checker))

                           torn?
                           (assoc :torn-write (torn-write-checker))

                           (:final-generator workload)
                           (assoc :recovery (recovery-checker)))))})))

(def cli-opts
  "Options beyond Jepsen's own."
  [["-w" "--workload NAME" "What to test."
    :default  default-workload
    :parse-fn keyword
    :validate [workloads (cli/one-of workloads)]]

   [nil "--nemesis FAULTS" (str "Faults, comma-separated: fault names, or the sets standard, all and none. "
                                "Names: " (str/join ", " (map name (sort nemesis/fault-names))))
    :id       :faults
    :default  #{}
    :parse-fn nemesis/parse-faults
    :validate [nemesis/valid-faults? "Unknown fault name"]]

   [nil "--nemesis-interval SECONDS" "About how long between nemesis operations."
    :default  10
    :parse-fn parse-double
    :validate [pos? "Must be positive"]]

   [nil "--rate HZ" "About how many operations a second, over every client."
    :default  100
    :parse-fn parse-double
    :validate [pos? "Must be positive"]]

   [nil "--binary PATH" "turboreld on the control node, uploaded to each node."
    :default "bin/turboreld"]

   [nil "--cli-binary PATH" "turborel, the command-line client, uploaded too if given."]

   [nil "--cert-dir DIR" "Where to make the certificate authority and the nodes' certificates; a new temporary directory if not given."]

   [nil "--socket-timeout MS" "How long a client waits on each read from the server before giving up."
    :default  10000
    :parse-fn parse-long]

   [nil "--connect-timeout SECONDS" "How long each step of connecting waits."
    :default  5
    :parse-fn parse-long]

   [nil "--tick-ms MS" "REPLICATION.TICK_MS. By default 100, or 500 where packet or slow-majority delays packets up to 300 ms, as a node's three ticks to connect must outlast the time a connection takes (doc/operator/09-replication.md)."
    :parse-fn parse-long]

   [nil "--recovery-time SECONDS" "How long to wait after healing before the final operations."
    :default  20
    :parse-fn parse-long]

   [nil "--final-time-limit SECONDS" "How long the final operations may take."
    :default  120
    :parse-fn parse-long]

   [nil "--faketime FACTOR" "Run each node's turboreld under libfaketime, its clock offset by up to 30 s and running at a rate within FACTOR of the others'."
    :parse-fn parse-double]

   [nil "--faketime-monotonic HOW" "With --faketime, leave CLOCK_MONOTONIC the kernel's (real), or fake it too (fake). libfaketime fakes it with values of the wall clock that the kernel's own timeouts, as of a futex, do not share, so a process's timed waits stop working."
    :default  :real
    :parse-fn keyword
    :validate [#{:fake :real} "Must be fake or real"]]

   [nil "--faketime-offset SECONDS" "With --faketime, how far either way each node's clock is offset at most."
    :default  30
    :parse-fn parse-long]

   [nil "--disk-size SIZE" "With disk-full, the size of each node's data file system."
    :default "512m"]

   [nil "--key-count N" "Keys a transaction workload works over at once."
    :default  10
    :parse-fn parse-long]

   [nil "--min-txn-length N" "The fewest operations in a transaction."
    :default  1
    :parse-fn parse-long]

   [nil "--max-txn-length N" "The most operations in a transaction."
    :default  4
    :parse-fn parse-long]

   [nil "--max-writes-per-key N" "The most writes to one key before it is retired."
    :default  32
    :parse-fn parse-long]

   [nil "--table-count N" "Tables a transaction workload spreads its keys over."
    :default  2
    :parse-fn parse-long]

   [nil "--consistency-models MODELS" "Elle's models to check each history against, comma-separated, in place of those of --isolation."
    :parse-fn (fn [s] (mapv keyword (str/split s #",")))]

   [nil "--isolation LEVEL" "The transactions' isolation level: read-committed, repeatable-read or serializable."
    :default  :serializable
    :parse-fn keyword
    :validate [isolation/levels "Must be read-committed, repeatable-read or serializable"]]

   [nil "--commit-at-end ON-OFF" "SESSION.COMMIT_AT_END of every session: on, the server's default, or off."
    :default  :on
    :parse-fn keyword
    :validate [#{:on :off} "Must be on or off"]]

   [nil "--[no-]role-check" "Begin each transaction by asking the node for its role, and refuse it on a node that is no primary. --no-role-check leaves the node to refuse what it does not take, to narrow down a finding; reads may then be served by a backup."
    :default true]

   [nil "--standalone" "One server, its database not replicated, to tell a finding of the group from one of the database alone. Needs --nodes naming one node."
    :default false]

   [nil "--hold-sessions" "users: each client keeps one session for its CREATE USERs, on the primary, until a statement fails, so they are in flight as the primary is deposed."
    :default false]

   [nil "--spread-setting NAME" "spread: the setting that bounds how many members one query's parts run on; 0 runs them on one node."
    :default "EXECUTOR.SPREAD_MEMBERS"]

   [nil "--spread-members N" "spread: how many members a spread read may use."
    :default 3
    :parse-fn parse-long]

   [nil "--read-only-setting NAME" "read-only: the database setting that turns the read-only switch on and off."
    :default "DATABASE.READ_ONLY"]

   [nil "--storage-limit-setting NAME" "storage-limit: the node setting that caps the bytes on disk."
    :default "STORAGE.MAX_BYTES"]

   [nil "--storage-limit BYTES" "storage-limit: the cap each node starts with; the final phase raises it fourfold."
    :default (* 256 1024 1024)
    :parse-fn parse-long]

   [nil "--[no-]raise-set" "storage-limit: besides each node's configuration file and SIGHUP, raise the cap by SET DATABASE on each node too. --no-raise-set raises it by the file and SIGHUP alone."
    :default true]

   [nil "--switchover-sql SQL" "The switchover fault's statement, run on the primary, {member} the named member's number."
    :default "ALTER DATABASE REPLICATION PRIMARY TO {member}"]

   [nil "--seed-setting NAME" "The seed fault's REPLICATION setting, naming the backup target a new member is made from."
    :default "REPLICATION.SEED_BACKUP"]

   [nil "--pool-bytes BYTES" "Each node's STORAGE.POOL_BYTES; 0 leaves the server's default. storage-limit sets 16 MiB unless this says otherwise."
    :parse-fn parse-long]

   [nil "--budget-bytes BYTES" "Each node's MEMORY.BUDGET_BYTES; 0 leaves the server's default. storage-limit sets 256 MiB unless this says otherwise."
    :parse-fn parse-long]

   [nil "--row-bytes N" "storage-limit: the characters of each row's filler, at most 2000."
    :default 2000
    :parse-fn parse-long]

   [nil "--routing HOW" "group: every client connects through every node's address, keeping the one that takes changes; pinned: each client connects to its own node alone."
    :default  :group
    :parse-fn keyword
    :validate [#{:group :pinned} "Must be group or pinned"]]])

(defn -main
  [& args]
  (cli/run! (merge (cli/single-test-cmd {:test-fn  turborel-test
                                         :opt-spec cli-opts})
                   (cli/serve-cmd))
            args))
