(ns jepsen.turborel.client
  "JDBC access to Turborel through turborel-jdbc: connections, transactions,
  and the classification of failures into definite (:fail) and indeterminate
  (:info) outcomes.

  Every workload's transaction runs here, at the test's isolation level
  (jepsen.turborel.isolation), autocommit off. Its first statement asks the
  node it reached for its own role in the replica group
  (INFORMATION_SCHEMA.REPLICAS, IS_SELF = 'YES'), and a node that is not
  PRIMARY is refused before anything else runs: a backup serves reads of what
  it holds, which may be behind (see doc/operator/09-replication.md), and the
  workloads verify the primary's guarantees. The replica-reads workload reads
  backups on purpose, through connections of its own."
  (:require [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
            [jepsen.util :as util]
            [jepsen.turborel.isolation :as isolation])
  (:import (java.sql Connection
                     DriverManager
                     PreparedStatement
                     ResultSet
                     SQLException
                     Statement)
           (java.util Properties)
           (java.util.concurrent Executor)))

(def client-port
  "The port turboreld takes clients at (SERVER.PORT)."
  7422)

(def user
  "The user the suite connects as: the database's first user, made by
  `turboreld --owner` as the group is created."
  "jepsen")

(def password
  "The password of `user`."
  "jepsen-password")

(defn base-params
  "The connection settings every URL carries: TLS verified against the suite's
  own certificate authority, and bounded connect steps."
  [test]
  [(str "tls_mode=verify-full")
   (str "tls_roots=" (:ca-file test))
   (str "connect_timeout=" (:connect-timeout test 5))])

(defn group-url
  "A URL naming every node, which the driver tries in an order drawn at random,
  keeping the one that takes changes (target=read-write), or the first it
  reaches if the test's :target is \"any\", as for a database held read
  only, where no node takes changes."
  [test]
  (str "jdbc:turborel://"
       (str/join "," (map #(str % ":" client-port) (:nodes test)))
       "/?"
       (str/join "&" (concat (base-params test)
                             [(str "target=" (:target test "read-write"))
                              "load_balance=random"]))))

(defn node-url
  "A URL of one node, whatever its role, of its default database or the one
  named database names."
  ([test node] (node-url test node nil))
  ([test node database]
   (str "jdbc:turborel://" node ":" client-port "/" database "?"
        (str/join "&" (base-params test)))))

(def direct-executor
  "turborel-jdbc's setNetworkTimeout does not use its executor, but JDBC asks
  for one."
  (reify Executor
    (execute [_ r] (.run ^Runnable r))))

(defn- props
  "The credentials of the suite's user, or those test's :login gives as
  [user password]."
  ^Properties [test]
  (let [[u p] (:login test [user password])]
    (doto (Properties.)
      (.setProperty "user" u)
      (.setProperty "password" p))))

(defn open!
  "Opens a connection to url, its reads bounded by the test's
  :socket-timeout (ms), at the test's :isolation level (SERIALIZABLE if it
  names none) with autocommit off.

  SESSION.COMMIT_AT_END is the server's, ON, unless the test's
  :commit-at-end says :off. Either way Connection.close rolls an open
  transaction back: turborel-jdbc sends ROLLBACK before it ends the session,
  or drops the connection unterminated if the ROLLBACK fails, which the
  server rolls back."
  ^Connection [test url]
  (let [conn (DriverManager/getConnection url (props test))]
    (try
      (when (= :off (:commit-at-end test))
        (with-open [st (.createStatement conn)]
          (.execute st "SET SESSION.COMMIT_AT_END = 'OFF'")))
      (.setNetworkTimeout conn direct-executor (:socket-timeout test 10000))
      (.setTransactionIsolation conn (isolation/jdbc-level
                                       (:isolation test :serializable)))
      (.setAutoCommit conn false)
      conn
      (catch Throwable t
        (util/meh (.close conn))
        (throw t)))))

(defn close!
  "Closes a connection, ignoring failures."
  [^Connection conn]
  (when conn
    (util/meh (.close conn))))

;; Statements

(defn- set-params!
  [^PreparedStatement ps params]
  (doseq [[i p] (map-indexed vector params)]
    (.setObject ps (int (inc i)) p)))

(defn- row-seq
  "The rows of a result set, each a vector of its columns."
  [^ResultSet rs]
  (let [n (.getColumnCount (.getMetaData rs))]
    (loop [rows (transient [])]
      (if (.next rs)
        (recur (conj! rows (mapv #(.getObject rs (int %)) (range 1 (inc n)))))
        (persistent! rows)))))

(defn query
  "Runs a query with params, returning a vector of row vectors."
  [^Connection conn sql & params]
  (with-open [ps (.prepareStatement conn sql)]
    (set-params! ps params)
    (with-open [rs (.executeQuery ps)]
      (row-seq rs))))

(defn direct-query
  "Runs sql directly, unprepared, as EXPLAIN must be, returning a vector of
  row vectors."
  [^Connection conn sql]
  (with-open [st (.createStatement conn)
              rs (.executeQuery st sql)]
    (row-seq rs)))

(defn execute!
  "Runs a statement with params, returning its update count."
  [^Connection conn sql & params]
  (with-open [ps (.prepareStatement conn sql)]
    (set-params! ps params)
    (.executeUpdate ps)))

(defn ddl!
  "Runs a statement without parameters, as DDL is run."
  [^Connection conn sql]
  (with-open [st (.createStatement conn)]
    (.execute st sql)))

(defn ->long
  "A JDBC number as a long, or nil."
  [x]
  (when (some? x) (long x)))

;; Failure classification

(defn sql-state
  "The SQLSTATE of an exception, or of the first SQLException in its causes."
  [^Throwable t]
  (loop [t t]
    (cond (nil? t)                 nil
          (instance? SQLException t) (or (.getSQLState ^SQLException t)
                                         (recur (.getCause t)))
          :else                    (recur (.getCause t)))))

(defn connection-state?
  "Is this SQLSTATE one that loses the connection: class 08 (but 08003, a
  connection that does not exist, told of one already closed)?"
  [state]
  (boolean (and state (str/starts-with? state "08"))))

(defn timeout?
  "Did the driver give up waiting on the server? turborel-jdbc reports it as
  SQLSTATE 08006, its message saying the server did not answer in time."
  [^Throwable t]
  (let [msg (str (.getMessage t))]
    (boolean (or (instance? java.net.SocketTimeoutException t)
                 (instance? java.util.concurrent.TimeoutException t)
                 (re-find #"(?i)did not answer in time|timed out|timeout" msg)))))

(defn classify
  "Takes the phase a transaction failed in, whether it wrote, and the failure's
  SQLSTATE (nil if none), and returns :fail if the transaction certainly did
  not commit, :info if it may have.

  - :connect, :role, :body: COMMIT was never sent. The server rolls back a
    transaction whose session ends or whose statement fails, so nothing of it
    commits, whatever the failure, a lost connection or a timeout included.
    A session whose database was opened again under it (SQLSTATE 08006
    saying so, RULES.md D1413, or TB910, which said so before) is taken as
    :info: what became of its transaction is not documented (`failed`).
  - :commit, read-only: nothing to commit, so nothing changed either way.
  - :commit, a write transaction:
      class 40 (40000, a commit failed and rolled back, -913; 40001, a
      serialization failure; 40002, a deferred constraint) and TB911 (a
      conflict refused at commit) are definite;
      08007 (a commit in doubt, -922), any other class 08 (the connection
      lost, a timeout), and anything that is not a rollback are
      indeterminate."
  [phase wrote? state]
  (case phase
    :connect :fail
    (:role :body) (if (= "TB910" state) :info :fail)
    :commit (cond (not wrote?)                          :fail
                  (nil? state)                          :info
                  (str/starts-with? state "40")         :fail
                  (= "TB911" state)                     :fail
                  :else                                 :info)))

(defn reopened?
  "Was the failure the server's telling a session or a login that its
  database was opened again (RULES.md D1413, D1427): SQLSTATE 08006 of a
  session of an earlier service, 08004 of a login during or across a
  reopen, or TB910, which said so before?"
  [^Throwable t]
  (let [state (sql-state t)
        ; turborel-jdbc may wrap the server's failure, as
        ; SQLTransientConnectionException of 08004, keeping it as the cause.
        msgs  (->> (iterate #(.getCause ^Throwable %) t)
                   (take-while some?)
                   (take 8)
                   (map #(str (.getMessage ^Throwable %))))]
    (boolean (or (= "TB910" state)
                 (and (#{"08004" "08006"} state)
                      (some #(re-find #"opened again|D1413|D1427" %) msgs))))))

(defn error-of
  "A compact description of a failure for the history."
  [phase ^Throwable t]
  (let [state (sql-state t)]
    (cond-> {:phase phase
             :class (.getSimpleName (class t))
             :msg   (let [m (str (.getMessage t))]
                      (if (< 300 (count m)) (subs m 0 300) m))}
      state         (assoc :sqlstate state)
      (instance? SQLException t)
      (assoc :sqlcode (.getErrorCode ^SQLException t)))))

(defn must-reconnect?
  "After a failure, is the connection of no further use? A connection lost
  (class 08, a timeout), a session refused (class 28, TB910), a node that is
  not the primary, or any failure at commit, whose session state we cannot
  trust."
  [phase ^Throwable t]
  (let [state (sql-state t)]
    (boolean (or (= phase :connect)
                 (= phase :role)
                 (= phase :commit)
                 (nil? state)
                 (connection-state? state)
                 ; A session whose user is gone, or whose database was
                 ; opened again under it ("begin another"), takes nothing
                 ; more.
                 (str/starts-with? state "28")
                 (= "TB910" state)
                 (timeout? t)))))

;; Roles

(def role-query
  "A node's own row of the replica group."
  "SELECT MEMBER, ROLE, VIEW_NUMBER, EPOCH FROM INFORMATION_SCHEMA.REPLICAS WHERE IS_SELF = 'YES'")

(defn role
  "The role this connection's node gives itself: a map of :member, :role
  (\"PRIMARY\", \"BACKUP\" or \"UNKNOWN\"), :view and :epoch, or nil."
  [conn]
  (when-let [[member role view epoch] (first (query conn role-query))]
    {:member (->long member)
     :role   (some-> role str str/trim)
     :view   (->long view)
     :epoch  (->long epoch)}))

;; Clients' connections

(defn conn-state
  "A client's connection holder: an atom of an open connection or nil,
  for a client of node, to the named database if one is given."
  ([] (conn-state nil))
  ([node] (conn-state node nil))
  ([node database] (atom nil :meta {:node node, :database database})))

(defn- open-retrying!
  "Opens a connection to url, connecting again, up to five times 200 ms
  apart, while a login is rejected because the database is being opened
  again (SQLSTATE 08004, RULES.md D1427). No statement has been sent, so a
  failure after is still definite."
  ^Connection [test url]
  (loop [i 0]
    (let [r (try (open! test url)
                 (catch java.sql.SQLException e
                   (if (and (< i 4) (reopened? e)) ::again (throw e))))]
      (if (= ::again r)
        (do (Thread/sleep 200) (recur (inc i)))
        r))))

(defn conn!
  "The open connection of holder, made if none is: to the group, keeping the
  node that takes changes, or with --routing pinned to the client's own node
  alone, whatever its role. A holder of a database served beside the
  default connects to that database of the test's first node, as each node
  serves its own."
  ^Connection [holder test]
  (or @holder
      (reset! holder
              (let [{:keys [node database]} (meta holder)]
                (open-retrying! test (cond database
                                           (node-url test (first (:nodes test)) database)

                                           (and node (= :pinned (:routing test)))
                                           (node-url test node)

                                           :else
                                           (group-url test)))))))

(defn drop-conn!
  [holder]
  (when-let [c @holder]
    (reset! holder nil)
    (close! c)))

(defn- rollback-quietly!
  [^Connection conn]
  (try (.rollback conn) true
       (catch Throwable t
         (info "ROLLBACK failed, so the connection is closed:" (.getMessage t))
         false)))

(defn abort!
  "Called from a transaction's body: rolls it back and completes its op as
  :fail with error, a definite outcome the workload decided on (an
  overdrawn account, say)."
  [error]
  (throw (ex-info "aborted by the workload" {:type ::abort, :error error})))

(defn- failed
  "op completed for the failure t in phase. A session whose database was
  opened again under it is in doubt, as TB910 was, wherever it is told."
  [holder op wrote? phase ^Throwable t]
  (let [state (sql-state t)
        type  (if (and (#{:role :body} phase) (reopened? t))
                :info
                (classify phase wrote? state))]
    (if (must-reconnect? phase t)
      (drop-conn! holder)
      (when-let [c @holder]
        (when-not (rollback-quietly! c)
          (drop-conn! holder))))
    (when-not (or state (instance? java.io.IOException t))
      (warn t "unexpected failure in" (:f op)))
    (assoc op :type type, :error (error-of phase t))))

(defrecord Result [value extra])

(defn result
  "A transaction body's result of value, with extra keys to merge into the
  completed op."
  [value extra]
  (Result. value extra))

(defn txn!
  "Runs (body conn) as one transaction on the primary, for op,
  and returns op completed: :ok with (body conn)'s value as :value, or the
  failure classified. wrote? says whether the transaction may write, so an
  indeterminate commit is :info. A body that returns (result v extra) gives
  the op the value v, and extra's keys merged into it."
  [holder test op wrote? body]
  (let [phase (volatile! :connect)]
    (try
      (let [conn (conn! holder test)]
        (vreset! phase :role)
        ; A server alone (--standalone), or a database served beside the
        ; default, has no replicas, and takes changes.
        (let [r (if (or (false? (:role-check test)) (:standalone test)
                        (:database (meta holder)))
                  {:role "PRIMARY"}
                  (role conn))]
          (when-not (= "PRIMARY" (:role r))
            (throw (ex-info "not the primary"
                            {:type ::not-primary, :role r})))
          (vreset! phase :body)
          (let [v (body conn)]
            (vreset! phase :commit)
            (.commit conn)
            (if (instance? Result v)
              (merge (assoc op :type :ok, :value (:value v), :member (:member r))
                     (:extra v))
              (assoc op :type :ok, :value v, :member (:member r))))))
      (catch clojure.lang.ExceptionInfo e
        (case (:type (ex-data e))
          ::not-primary
          (do (drop-conn! holder)
              (assoc op :type :fail, :error {:phase :role
                                             :not-primary (:role (ex-data e))}))

          ::abort
          (do (when-let [c @holder]
                (when-not (rollback-quietly! c)
                  (drop-conn! holder)))
              (assoc op :type :fail, :error (:error (ex-data e))))

          (failed holder op wrote? @phase e)))
      (catch Throwable t
        (failed holder op wrote? @phase t)))))

(defmacro with-txn
  "(with-txn [conn holder test op wrote?] body...)"
  [[conn holder test op wrote?] & body]
  `(txn! ~holder ~test ~op ~wrote? (fn [~(vary-meta conn assoc :tag `Connection)] ~@body)))

;; Setup

(defn transient-state?
  "Is a failure of this SQLSTATE one that waiting may cure, while the group
  elects a primary, makes its first user or a node comes back: none, a
  connection's (class 08), a credential refused before the first user is
  made (class 28), a node not taking changes (class 25), a rollback (class
  40), a conflict, a cancel or a read-after timeout?"
  [state]
  (or (nil? state)
      (some #(str/starts-with? state %) ["08" "28" "25" "40"])
      (contains? #{"TB911" "TB920" "TBR01"} state)))

(defn with-admin-conn
  "Calls (f conn) on an autocommit connection to the primary, retrying for
  up to timeout-ms while the group elects one or a node is down. A failure
  to connect is always tried again; a failure of f only if it is transient
  and retry-f? (default true) says f may run twice."
  ([test timeout-ms f]
   (with-admin-conn test timeout-ms true f))
  ([test timeout-ms retry-f? f]
   (let [deadline (+ (System/currentTimeMillis) timeout-ms)]
     (loop [attempt 1]
       (let [phase (volatile! :connect)
             r     (try
                     (let [conn (open! test (group-url test))]
                       (try (.setAutoCommit conn true)
                            (vreset! phase :run)
                            {:ok (f conn)}
                            (finally (close! conn))))
                     (catch Throwable t
                       (if (and (< (System/currentTimeMillis) deadline)
                                (or (= :connect @phase)
                                    (and retry-f? (transient-state? (sql-state t)))))
                         (do (when (zero? (mod attempt 10))
                               (info "waiting for the primary:" (.getMessage t)))
                             ::retry)
                         (throw t))))]
         (if (= ::retry r)
           (do (Thread/sleep 1000) (recur (inc attempt)))
           (:ok r)))))))

(defn schema-exists?
  [conn schema]
  (seq (query conn "SELECT SCHEMA_NAME FROM INFORMATION_SCHEMA.SCHEMATA WHERE SCHEMA_NAME = ?"
              (str/upper-case schema))))

(defn create-schema!
  "Makes the schema the suite's user works in by default, its own name's
  (CREATE SCHEMA AUTHORIZATION), unless it is there."
  [test]
  (with-admin-conn
    test 180000
    (fn [conn]
      (when-not (schema-exists? conn user)
        (info "creating schema" (str/upper-case user))
        (ddl! conn (str "CREATE SCHEMA AUTHORIZATION " (str/upper-case user)))))))

(defn table-exists?
  [conn table]
  (seq (query conn (str "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES"
                        " WHERE TABLE_NAME = ?")
              (str/upper-case table))))

(def ^:private schema-lock (Object.))

(defn create-tables!
  "Creates each table of [name ddl] that does not exist yet. Serialized
  across the clients of this JVM, so only the first client makes them."
  [test tables]
  (locking schema-lock
    (with-admin-conn
      test 180000
      (fn [conn]
        (doseq [[table ddl] tables]
          (when-not (table-exists? conn table)
            (info "creating" table)
            (ddl! conn ddl)))))))
