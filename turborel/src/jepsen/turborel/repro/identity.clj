(ns jepsen.turborel.repro.identity
  "A reproduction of duplicate identity values, outside Jepsen: threads, each
  with a connection of its own, autocommit off, insert rows of a table with an
  identity column in a loop, reading each row's ID back through FINAL TABLE,
  and commit each insert. Then the IDs returned are compared with each other
  and with the table's.

      lein run -m jepsen.turborel.repro.identity HOST USER PASSWORD MODE THREADS INSERTS

  HOST is a host, or the path of the server's Unix socket. MODE is prepared
  (one PreparedStatement a thread, executed in a loop) or statement (a plain
  Statement's executeQuery of the same text each time). Prints the counts as
  EDN, and exits 1 if any ID was returned twice."
  (:gen-class)
  (:import (java.sql Connection DriverManager PreparedStatement ResultSet Statement)
           (java.util Properties)
           (java.util.concurrent ConcurrentLinkedQueue Executors TimeUnit)))

(def insert "SELECT ID FROM FINAL TABLE (INSERT INTO IDENTITY_REPRO (TAG) VALUES (1))")

(defn connect
  ^Connection [host user password]
  (let [p (doto (Properties.)
            (.setProperty "host" host)
            (.setProperty "user" user)
            (.setProperty "password" password))]
    (DriverManager/getConnection "jdbc:turborel://localhost/" p)))

(defn one-id
  [^ResultSet rs]
  (with-open [rs rs]
    (when (.next rs) (.getLong rs 1))))

(defn worker
  "Inserts n rows on its own connection, putting each ID returned on out."
  [host user password mode n ^ConcurrentLinkedQueue out]
  (fn []
    (with-open [c (connect host user password)]
      (.setAutoCommit c false)
      (.setTransactionIsolation c Connection/TRANSACTION_SERIALIZABLE)
      (case mode
        "prepared"  (with-open [ps (.prepareStatement c insert)]
                      (dotimes [_ n]
                        (.add out (one-id (.executeQuery ps)))
                        (.commit c)))
        "statement" (with-open [st (.createStatement c)]
                      (dotimes [_ n]
                        (.add out (one-id (.executeQuery st insert)))
                        (.commit c)))))))

(defn -main
  [host user password mode threads inserts]
  (let [threads (parse-long threads)
        inserts (parse-long inserts)
        out     (ConcurrentLinkedQueue.)]
    (with-open [c (connect host user password)]
      (.setAutoCommit c true)
      (with-open [st (.createStatement c)]
        ; The user's default schema, its own name's, is made if it is not
        ; there; a database's first user has none.
        (try (.execute st (str "CREATE SCHEMA AUTHORIZATION " (.toUpperCase ^String user)))
             (catch Exception _ nil))
        (try (.execute st "DROP TABLE IDENTITY_REPRO CASCADE") (catch Exception _ nil))
        (.execute st "CREATE TABLE IDENTITY_REPRO (ID BIGINT GENERATED ALWAYS AS IDENTITY, TAG INTEGER NOT NULL)")))
    (let [pool (Executors/newFixedThreadPool threads)
          fs   (doall (for [_ (range threads)]
                        (let [f (worker host user password mode inserts out)
                              ^Callable task (fn [] (f) nil)]
                          (.submit pool task))))]
      (doseq [f fs] (.get ^java.util.concurrent.Future f))
      (.shutdown pool)
      (.awaitTermination pool 1 TimeUnit/MINUTES))
    (let [returned (vec out)
          dups     (->> (frequencies returned) (filter #(< 1 (val %))) (into (sorted-map)))
          table    (with-open [c (connect host user password)]
                     (.setAutoCommit c true)
                     (with-open [st (.createStatement c)
                                 rs (.executeQuery st "SELECT ID FROM IDENTITY_REPRO")]
                       (loop [ids (transient [])]
                         (if (.next rs) (recur (conj! ids (.getLong rs 1))) (persistent! ids)))))
          told     (set returned)
          r        {:mode          mode
                    :threads       threads
                    :inserts       (* threads inserts)
                    :returned      (count returned)
                    :distinct      (count told)
                    :duplicates    dups
                    :table-rows    (count table)
                    :table-distinct (count (set table))
                    :never-told    (vec (take 32 (sort (remove told table))))}]
      (prn r)
      (shutdown-agents)
      (System/exit (if (seq dups) 1 0)))))
