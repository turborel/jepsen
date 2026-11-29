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
                    [net :as net]
                    [tests :as tests]]
            [jepsen.checker.timeline :as timeline]
            [jepsen.os.debian :as debian]
            [jepsen.turborel [db :as db]
                             [nemesis :as nemesis]]
            [jepsen.turborel.workload [append :as append]])
  (:import (java.nio.file Files)
           (java.nio.file.attribute FileAttribute)))

(def workloads
  "Every workload, by name, each a function of the options to a map of
  :client, :generator, :checker, and optionally :final-generator and
  :wrap-generator."
  {:append append/workload})

(def default-workload :append)

(defn informational
  "A checker whose result is kept, but which never makes the test invalid:
  for what describes a run rather than judging it."
  [c]
  (reify checker/Checker
    (check [_ test history opts]
      (assoc (checker/check c test history opts) :valid? true))))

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
        opts          (assoc opts
                             :cert-dir cert-dir
                             :ca-file  (str cert-dir "/ca.pem")
                             :lazyfs   (or (:lazyfs opts) (contains? faults :lazyfs))
                             :disk-full (contains? faults :disk-full))
        db            (db/db opts)
        workload      ((workloads workload-name) opts)
        pkg           (nemesis/package {:db       db
                                        :faults   faults
                                        :interval (:nemesis-interval opts)})]
    (merge tests/noop-test
           opts
           {:name      (str "turborel " (name workload-name) " "
                            (if (seq faults)
                              (str/join "," (map name (sort faults)))
                              "none"))
            :os        debian/os
            :db        db
            :net       net/iptables
            :client    (:client workload)
            :nemesis   (:nemesis pkg)
            :generator (generator opts workload pkg)
            :pure-generators true
            :checker   (checker/compose
                         (cond-> {:workload   (:checker workload)
                                  :perf       (checker/perf {:nemeses (:perf pkg)})
                                  :clock      (checker/clock-plot)
                                  :stats      (informational (checker/stats))
                                  :exceptions (checker/unhandled-exceptions)
                                  :panics     (checker/log-file-pattern
                                                #"panicked at|RUST_BACKTRACE"
                                                "stdout.log")}
                           (contains? faults :member)
                           (assoc :members (nemesis/member-checker))))})))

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

   [nil "--tick-ms MS" "REPLICATION.TICK_MS."
    :default  100
    :parse-fn parse-long]

   [nil "--recovery-time SECONDS" "How long to wait after healing before the final operations."
    :default  20
    :parse-fn parse-long]

   [nil "--final-time-limit SECONDS" "How long the final operations may take."
    :default  120
    :parse-fn parse-long]

   [nil "--faketime FACTOR" "Run each node's turboreld under libfaketime, its clock offset by up to 30 s and running at a rate within FACTOR of the others'."
    :parse-fn parse-double]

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

   [nil "--consistency-models MODELS" "Elle's models to check each history against, comma-separated."
    :default  [:strict-serializable :serializable :snapshot-isolation]
    :parse-fn (fn [s] (mapv keyword (str/split s #",")))]])

(defn -main
  [& args]
  (cli/run! (merge (cli/single-test-cmd {:test-fn  turborel-test
                                         :opt-spec cli-opts})
                   (cli/serve-cmd))
            args))
