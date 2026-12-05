(ns jepsen.turborel.db
  "Installs, configures, starts, kills, pauses and tears down turboreld on
  each node, as a replica group (doc/operator/09-replication.md).

  Each node is given, in a configuration file (doc/operator/02-turboreld.md):
  its own member number, REPLICATION.REPLICA; every member,
  REPLICATION.MEMBERS; the authority the members verify each other against,
  REPLICATION.CA; and the certificate it presents, SERVER.TLS_CERTIFICATE and
  SERVER.TLS_KEY, the same paths on every node. Clients connect over TLS
  (SERVER.TLS REQUIRED). The group is created by starting every node over an
  empty directory with `--owner jepsen`, its password read from standard
  input; later starts of a node over its files are given no --owner.

  The group's members change while the test runs (jepsen.turborel.nemesis's
  membership faults). This DB keeps the members it believes the group has,
  and the numbers ever given, in its state atom: a node is started only while
  it is a member, with the members as they stand, and a number is never given
  twice."
  (:require [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
            [jepsen [control :as c]
                    [core :as jepsen]
                    [db :as db]
                    [faketime :as faketime]
                    [lazyfs :as lazyfs]
                    [random :as rand]
                    [util :as util :refer [meh]]]
            [jepsen.control.util :as cu]
            [jepsen.turborel [certs :as certs]
                             [client :as tc]]
            [clj-commons.slingshot :refer [try+]]))

(def replication-port 7423)

(def dir         "/opt/turborel")
(def bin-dir     (str dir "/bin"))
(def bin         (str bin-dir "/turboreld"))
(def cli-bin     (str bin-dir "/turborel"))
(def wrapper     (str dir "/run"))
(def cert-dir    (str dir "/certs"))
(def ca-file     (str cert-dir "/ca.pem"))
(def cert-file   (str cert-dir "/node.pem"))
(def key-file    (str cert-dir "/node.key"))
(def config-file (str dir "/turboreld.toml"))
(def password-file (str dir "/password"))

(def base-dir    "/var/lib/turborel")
(def data-dir    (str base-dir "/data"))
(def fill-file   (str base-dir "/jepsen-disk-fill"))
(def side-dir    (str base-dir "/side"))

(def log-dir     "/var/log/turborel")
(def log-file    (str log-dir "/turboreld.log"))
(def stdout-file (str log-dir "/stdout.log"))
(def listing-file (str log-dir "/data-listing.txt"))
(def pid-file    "/var/run/turboreld.pid")

;; Membership state

(defn initial-state
  "Members 1 to n, in the order of the test's nodes."
  [nodes]
  {:members (into (sorted-map) (map-indexed (fn [i n] [n (inc i)]) nodes))
   :next    (inc (count nodes))
   :given   (set (range 1 (inc (count nodes))))
   :removed {}})

(defn members-text
  "REPLICATION.MEMBERS of a members map {node number}, by number."
  [members]
  (->> members
       (sort-by val)
       (map (fn [[node n]] (str n "=" node ":" replication-port)))
       (str/join ",")))

(defn member-number
  [db node]
  (get-in @(:state db) [:members node]))

;; Files on the node

(defn config
  "The configuration file of a node: its settings, read as it starts, and
  extra, a map of REPLICATION's further keys to their TOML values."
  ([test number members] (config test number members nil))
  ([test number members extra]
    (str "# Written by the Jepsen suite as the node starts.\n"
         "[SERVER]\n"
         "HOST = [\"0.0.0.0\"]\n"
         "PORT = " tc/client-port "\n"
         "TLS = \"REQUIRED\"\n"
         "TLS_CERTIFICATE = \"" cert-file "\"\n"
         "TLS_KEY = \"" key-file "\"\n"
         "SHUTDOWN_TIMEOUT_MS = 5_000\n"
         "IDLE_IN_TRANSACTION_TIMEOUT_MS = 60_000\n"
         (when-let [ds (seq (:side-databases test))]
           (str "DATABASES = \""
                (str/join "," (map (fn [[d _]] (str d "=" side-dir "/" d)) ds))
                "\"\n"))
         "\n"
         ; STORAGE.MAX_BYTES, STORAGE.POOL_BYTES and MEMORY.BUDGET_BYTES,
         ; where the test gives them; 0 leaves the server's default.
         (let [cap    (:storage-max-bytes test)
               pool   (:pool-bytes test)
               budget (:budget-bytes test)]
           (str (when (or cap (and pool (pos? pool)))
                  (str "[STORAGE]\n"
                       (when cap (str "MAX_BYTES = " cap "\n"))
                       (when (and pool (pos? pool)) (str "POOL_BYTES = " pool "\n"))
                       "\n"))
                (when (and budget (pos? budget))
                  (str "[MEMORY]\nBUDGET_BYTES = " budget "\n\n"))))
         "[LOCKS]\n"
         "WAIT = " (if (:lock-wait test true) "true" "false") "\n"
         "TIMEOUT_MS = 5_000\n"
         "\n"
         (if (:standalone test)
           "# --standalone: one server, its database not replicated.\n"
           (str "[REPLICATION]\n"
                "REPLICA = " number "\n"
                "MEMBERS = \"" (members-text members) "\"\n"
                "CA = \"" ca-file "\"\n"
                "TICK_MS = " (:tick-ms test 100) "\n"
                (apply str (for [[k v] extra] (str k " = " v "\n"))))))))

(defn faketime-spec
  "libfaketime's FAKETIME of a clock: its offset, and its rate unless it is
  the real one."
  [clock]
  (str (if (neg? (:offset clock)) "-" "+") (Math/abs (long (:offset clock))) "s"
       (when-not (== 1.0 (double (:rate clock)))
         (str " x" (float (:rate clock))))))

(defn wrapper-script
  "The script turboreld is started through. It reads the first user's
  password from standard input, as `--owner` asks, and runs under libfaketime
  if the test gives this node a clock of its own. With :faketime-monotonic
  :real, libfaketime fakes the wall clock alone and leaves CLOCK_MONOTONIC
  as the kernel keeps it."
  [test clock]
  (str "#!/bin/sh\n"
       (when clock
         (str "export FAKETIME=\"" (faketime-spec clock) "\"\n"
              (when (= :real (:faketime-monotonic test))
                "export FAKETIME_DONT_FAKE_MONOTONIC=1\n")))
       "exec "
       (when clock "faketime -m -f \"$FAKETIME\" ")
       bin " \"$@\" < " password-file "\n"))

(defn install!
  [test node]
  (c/su
    (c/exec :mkdir :-p bin-dir cert-dir log-dir base-dir)
    (info "Uploading turboreld from" (:binary test))
    (c/upload [(:binary test)] bin)
    (c/exec :chmod "0755" bin)
    (when-let [cli (:cli-binary test)]
      (c/upload [cli] cli-bin)
      (c/exec :chmod "0755" cli-bin))
    (let [d (:cert-dir test)]
      (c/upload [(certs/ca-file d)] ca-file)
      (c/upload [(certs/node-cert-file d node)] cert-file)
      (c/upload [(certs/node-key-file d node)] key-file))
    (c/exec :chmod "0600" key-file)
    (cu/write-file! (str tc/password "\n") password-file)
    (c/exec :chmod "0600" password-file)
    (info "turboreld version:" (c/exec bin :--version))))

(defn mount-disk!
  "With the disk-full fault, the data lives on a tmpfs of its own, so filling
  it fills no other node's disk nor the host's."
  [test]
  (when (:disk-full test)
    (c/su
      ; findmnt fails if base-dir is no mount point yet.
      (when-not (re-find #"tmpfs" (try (c/exec :findmnt :-n :-o "FSTYPE" base-dir)
                                       (catch Exception _ "")))
        (c/exec :mount :-t :tmpfs :-o (str "size=" (:disk-size test "512m"))
                :tmpfs base-dir)))))

(defn umount-disk!
  []
  (c/su (meh (c/exec :umount :-l base-dir))))

;; lazyfs, with torn writes

(def log-segment
  "The log's first segment, under the data directory: every log write of a
  run of a few minutes goes to it."
  "log/segment-0000000000.log")

(defn torn-write-config
  "lazyfs's split_write fault: the occurrence-th write to the log's first
  segment is split in three, its first part alone persisted, and lazyfs then
  crashes, as power lost mid-write would leave the file (see lazyfs 0.3.0's
  README). lazyfs matches the file by its path in the directory backing the
  mount."
  [lazyfs occurrence]
  (str "\n[[injection]]\n"
       "type=\"split_write\"\n"
       "file=\"" (:data-dir lazyfs) "/" log-segment "\"\n"
       "occurrence=" occurrence "\n"
       "parts=3\n"
       "persist=[1]\n"))

(defn mount-lazyfs!
  "Mounts lazyfs as jepsen.lazyfs/mount! does, its configuration given extra
  sections, as a torn write's."
  [{:keys [dir data-dir lazyfs-dir chown user config-file log-file] :as lazyfs} extra]
  (c/su
    (c/exec :mkdir :-p dir data-dir)
    (c/exec :chown chown dir)
    (c/exec :chown :-R chown lazyfs-dir)
    (c/exec :touch log-file)
    (cu/write-file! (str (lazyfs/config lazyfs) extra) config-file)
    (lazyfs/start-daemon! lazyfs)
    (util/await-fn (fn [] (or (re-find #"lazyfs" (c/exec :findmnt dir))
                              (throw (ex-info "lazyfs not mounted" {:dir dir}))))
                   {:retry-interval 500, :log-interval 5000
                    :log-message "Waiting for lazyfs to mount"}))
  lazyfs)

(declare signal! start-node!)

(defn tear-write!
  "On this node: stops turboreld, flushes lazyfs's cache to its directory and
  mounts it again with a split_write fault on the occurrence-th write of the
  log to come, starts turboreld, and waits up to a minute for the write to
  crash lazyfs. Returns whether it did."
  [test db node occurrence]
  (let [l (:lazyfs db)]
    (c/su
      (signal! "KILL")
      (meh (lazyfs/checkpoint! l))
      (meh (c/exec :fusermount :-uz (:dir l)))
      (mount-lazyfs! l (torn-write-config l occurrence)))
    (start-node! test db node false)
    (loop [i 0]
      (cond (not (c/su (lazyfs/mounted? l))) true
            (< i 120)                        (do (Thread/sleep 500) (recur (inc i)))
            :else                            false))))

;; Processes

(defn signal!
  "Sends signal (as pkill names it: KILL, TERM, STOP, CONT) to every process
  named turboreld. pkill -x matches the process's name, not its command line,
  so neither the shell running it nor another command that mentions the name
  is signalled."
  [signal]
  (c/su
    (try+ (c/exec :pkill (str "-" signal) :-x "turboreld")
          ; No process matched
          (catch [:exit 1] _ nil))))

(defn running?
  []
  (try (c/exec :pgrep :-x "turboreld") true
       (catch Exception _ false)))

(defn start-node!
  "Starts turboreld on this node as member number of members. owner? gives
  `--owner`, which only the group's first start does."
  [test db node owner?]
  (let [state  @(:state db)
        number (get-in state [:members node])]
    (if-not number
      (do (info node "is no member of the group; not starting it")
          :not-member)
      (c/su
        ; A torn write crashes lazyfs, and its mount with it: turboreld is
        ; stopped and the directory mounted again, with the writes lazyfs
        ; had persisted, and no fault configured.
        (when-let [l (:lazyfs db)]
          (when-not (lazyfs/mounted? l)
            (info "lazyfs is not mounted at" (:dir l) "(a torn write crashed it?); mounting it again")
            (signal! "KILL")
            (meh (c/exec :fusermount :-uz (:dir l)))
            (mount-lazyfs! l "")))
        (if (running?)
          :already-running
          (do
            (cu/write-file! (config test number (:members state)
                                    (get-in state [:extra-config node]))
                            config-file)
            (cu/write-file! (wrapper-script test (get-in db [:clocks node])) wrapper)
            (c/exec :chmod "0755" wrapper)
            (cu/start-daemon!
              {:logfile           stdout-file
               :pidfile           pid-file
               :chdir             dir
               :match-executable? false}
              wrapper
              :--dir    data-dir
              :--log    log-file
              :--config config-file
              (when (and owner? (not (:standalone test))) [:--owner tc/user]))
            :started))))))

(defn kill-node!
  [db]
  (c/su
    (signal! "KILL")
    (meh (c/exec :rm :-f pid-file))
    (when-let [l (:lazyfs db)]
      ; A lazyfs a torn write crashed answers no command, and has nothing
      ; left to lose.
      (try (lazyfs/lose-unfsynced-writes! l)
           (catch Exception e
             (warn "lazyfs did not lose its un-fsynced writes (crashed?):" (.getMessage e)))))
    :killed))

(defn stop-node!
  "Stops turboreld cleanly, by SIGTERM, waiting up to 30 s for it to close
  the database; then kills it."
  [db]
  (c/su
    (signal! "TERM")
    (loop [i 0]
      (when (and (running?) (< i 60))
        (Thread/sleep 500)
        (recur (inc i))))
    (when (running?)
      (warn "turboreld did not stop within 30 s of SIGTERM; killing it")
      (signal! "KILL"))
    (meh (c/exec :rm :-f pid-file))
    :stopped))

(defn await-port!
  [timeout-ms]
  (cu/await-tcp-port tc/client-port {:timeout timeout-ms
                                      :log-interval 10000}))

;; Roles, asked of each node

(defn node-role
  "The role node gives itself, or nil if it cannot be asked in time."
  [test node]
  (try
    (let [conn (tc/open! (assoc test :connect-timeout 2 :socket-timeout 3000)
                          (tc/node-url test node))]
      (try (.setAutoCommit conn true)
           (tc/role conn)
           (finally (tc/close! conn))))
    (catch Exception _ nil)))

(defn roles
  "A map of each member node to the role it gives itself, asked in parallel."
  [test db]
  (let [nodes (keys (:members @(:state db)))
        fs    (into {} (map (fn [n] [n (future (node-role test n))]) nodes))]
    (into {} (map (fn [[n f]] [n (deref f 6000 nil)]) fs))))

(defn primary
  "The node the group's primary is on, as the nodes say, or nil: of
  several, the latest by epoch and then view, as a view's number starts
  again at 0 in each epoch."
  [test db]
  (->> (roles test db)
       (filter (fn [[_ r]] (= "PRIMARY" (:role r))))
       (sort-by (fn [[_ r]] [(- (or (:epoch r) 0)) (- (or (:view r) 0))]))
       ffirst))

(defn view-primary
  "The node that is the primary of the latest view any node knows, by epoch
  and then view, whether it serves yet or not: a node says PRIMARY of a view
  it serves, and UNKNOWN of one whose primary it is but whose majority has
  not lately confirmed it. Or nil."
  [test db]
  (->> (roles test db)
       (filter (fn [[_ r]] (#{"PRIMARY" "UNKNOWN"} (:role r))))
       (sort-by (fn [[_ r]] [(- (or (:epoch r) 0)) (- (or (:view r) 0))]))
       ffirst))

(defn clocks
  "With --faketime, a clock for each node, offset by up to --faketime-offset
  seconds either way and running at a rate within the factor :faketime gives.
  A factor of 1 runs every clock at the real rate."
  [test]
  (when-let [factor (:faketime test)]
    (let [o (long (:faketime-offset test 30))]
      (into {} (map (fn [n] [n {:offset (if (pos? o) (- (rand/long (inc (* 2 o))) o) 0)
                                :rate   (if (<= factor 1.0) 1.0 (faketime/rand-factor factor))}])
                    (:nodes test))))))

(defn listening-ms
  "The time, in ms since the epoch, of the last listening event of this
  node's diagnostics log: a timestamp of turboreld's own clock."
  []
  (when-let [line (last (str/split-lines
                          (try (c/exec :grep "\"event\":\"listening\"" log-file)
                               (catch Exception _ ""))))]
    (when-let [[_ t] (re-find #"\"time\":\"([^\"]+)\"" line)]
      (.toEpochMilli (java.time.Instant/parse t)))))

(defn check-clock!
  "Compares the time turboreld stamped its listening event with, a moment
  ago, with this node's real time, and records the difference beside the
  offset --faketime gave the node: whether the skew reached turboreld."
  [db node]
  (let [logged (listening-ms)
        now    (parse-long (str/trim (c/exec :date "+%s%3N")))
        clock  (get (:clocks db) node)]
    (swap! (:clock-check db) assoc node
           {:measured-offset-ms (when logged (- logged now))
            :expected-offset-ms (if clock (* 1000 (long (:offset clock))) 0)
            :rate               (if clock (double (:rate clock)) 1.0)})))

(defrecord TurborelDB [state clocks lazyfs clock-check]
  db/DB
  (setup! [db test node]
    (when (= node (first (:nodes test)))
      (certs/generate! (:cert-dir test) (:nodes test)))
    (jepsen/synchronize test)
    (install! test node)
    (mount-disk! test)
    (when lazyfs
      (lazyfs/install!)
      (mount-lazyfs! lazyfs ""))
    (c/su (c/exec :mkdir :-p data-dir))
    (when (:standalone test)
      ; A database kept in a directory and not replicated is given its
      ; first user by `user add`, before it is served.
      (c/su (c/exec bin :--dir data-dir :user :add tc/user :--owner
                    :< password-file)))
    ; Databases served beside the default, each this node's own, made
    ; with the suite's user as owner and given their own configuration.
    (doseq [[d conf] (:side-databases test)]
      (let [d-dir (str side-dir "/" d)]
        (c/su (c/exec :mkdir :-p side-dir)
              (c/exec bin :--dir d-dir :user :add tc/user :--owner :< password-file)
              (when conf (cu/write-file! conf (str d-dir "/turboreld.toml"))))))
    (start-node! test db node true)
    (await-port! 120000)
    (check-clock! db node)
    (jepsen/synchronize test)
    (when (= node (first (:nodes test)))
      (info "Waiting for the group to elect a primary and make its first user")
      (tc/with-admin-conn test 180000
        (fn [conn] (tc/query conn "VALUES 1")))
      (tc/create-schema! test)
      (info "The group serves; roles:" (roles test db)))
    (jepsen/synchronize test))

  (teardown! [db test node]
    (c/su
      (meh (signal! "KILL"))
      (meh (c/exec :rm :-f pid-file))
      (when lazyfs (meh (lazyfs/umount! lazyfs)))
      (meh (c/exec :rm :-f fill-file))
      (umount-disk!)
      (c/exec :rm :-rf base-dir log-dir)
      (c/exec :mkdir :-p log-dir)))

  db/LogFiles
  (log-files [db test node]
    (c/su
      (meh (c/exec :ls :-laR base-dir :> listing-file))
      (meh (c/exec :du :-sh data-dir :>> listing-file)))
    (merge {log-file     "turboreld.log"
            stdout-file  "stdout.log"
            listing-file "data-listing.txt"
            config-file  "turboreld.toml"}
           (when lazyfs
             {(:log-file lazyfs) "lazyfs.log"})))

  db/Kill
  (start! [db test node]
    (start-node! test db node false))

  (kill! [db test node]
    (kill-node! db))

  db/Pause
  (pause! [db test node]
    (signal! "STOP")
    :paused)

  (resume! [db test node]
    (signal! "CONT")
    :resumed)

  db/Primary
  (setup-primary! [db test node])

  (primaries [db test]
    (if-let [p (primary test db)] [p] [])))

(defn db
  "A Turborel DB for a test of these nodes."
  [opts]
  (map->TurborelDB
    {:state  (atom (initial-state (:nodes opts)))
     :clock-check (atom {})
     :clocks (clocks opts)
     :lazyfs (when (:lazyfs opts)
               (lazyfs/lazyfs {:dir data-dir
                               :lazyfs-dir (str base-dir "/lazyfs")}))}))
