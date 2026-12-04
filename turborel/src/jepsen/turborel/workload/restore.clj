(ns jepsen.turborel.workload.restore
  "Recovery to a point in time, by several restores at once.

  Setup archives the log to a directory on the test's first node
  (ARCHIVE.TARGET, ARCHIVE.MODE ON, a segment archived within a second) and
  takes a backup there. Clients insert unique rows into RESTORE_ROWS, and
  now and then one makes a restore point (CREATE RESTORE POINT) or takes
  another backup. At the end, once the archive holds the whole log, the
  latest restore points are each restored at once, by `turboreld --restore
  --archive --until-point`, into directories of their own, and each restored
  database is served alone on another port and read.

  Checked, for each restore point P: its restore holds every insert
  acknowledged before P was asked for, and none asked for after P was
  made; each restore succeeded; and no two restores claimed one timeline.

  Run it against one node (--standalone): the archive and the backups are
  that node's, and a group's primary moving would leave each member's
  archive a part of the log.

  The workload needs CREATE RESTORE POINT; without it, it is skipped."
  (:require [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
            [jepsen [checker :as checker]
                    [client :as client]
                    [control :as c]
                    [generator :as gen]
                    [history :as h]
                    [random :as rand]
                    [util :refer [meh]]]
            [jepsen.control.util :as cu]
            [jepsen.turborel [client :as tc]
                             [db :as db]
                             [gate :as gate]])
  (:import (java.sql Connection)))

(def table "RESTORE_ROWS")
(def archive-dir "/var/lib/turborel-archive")
(def backup-dir "/var/lib/turborel-backups")
(def restored-dir "/var/lib/turborel-restored")
(def restored-port 7500)
(def restores
  "How many restore points the final phase restores at once."
  3)

(def next-id (atom 0))
(def next-point (atom 0))

(def made
  "The restore points made, in order."
  (atom []))

(defn- with-admin
  [test f]
  (tc/with-admin-conn test 60000 false f))

(defn- restore!
  "Restores point into its own directory on node; returns what turboreld
  said, with the timeline it claimed."
  [node point]
  (let [dir (str restored-dir "/" point)
        out (try (c/su (c/exec :rm :-rf dir)
                       (c/exec :mkdir :-p restored-dir)
                       (c/exec db/bin :--dir dir :--restore backup-dir
                               :--archive archive-dir :--until-point point
                               (c/lit "2>&1")))
                 (catch Exception e
                   (let [d (ex-data e)]
                     (str "failed: " (or (not-empty (:out d)) (:err d) (.getMessage e))))))]
    {:point    point
     :output   out
     :ok?      (boolean (re-find #"^restored " (str out)))
     :timeline (some->> (re-find #"as timeline (\d+)" (str out)) second parse-long)}))

(defn- read-restored!
  "Serves the restored database of point alone on another port, reads its
  rows' IDs, and stops it."
  [test node point]
  (let [dir (str restored-dir "/" point)
        pid (str "/var/run/turboreld-" point ".pid")]
    (c/on-nodes test [node]
                (fn [_ _]
                  (c/su (cu/start-daemon!
                          {:logfile (str db/log-dir "/restored-" point ".log")
                           :pidfile pid
                           :chdir   db/dir
                           ; The node's own turboreld runs too.
                           :match-executable? false}
                          db/bin
                          :--dir dir
                          :--set (str "SERVER.PORT=" restored-port)
                          :--set "SERVER.HOST=0.0.0.0"
                          :--set "SERVER.TLS=REQUIRED"
                          :--set (str "SERVER.TLS_CERTIFICATE=" db/cert-file)
                          :--set (str "SERVER.TLS_KEY=" db/key-file)
                          :--set "ARCHIVE.MODE=OFF"))))
    (try
      (let [url (str/replace (tc/node-url test node) (str ":" tc/client-port "/")
                             (str ":" restored-port "/"))
            deadline (+ (System/currentTimeMillis) 60000)]
        (loop []
          (let [r (try (let [^Connection conn (tc/open! test url)]
                         (try (.setAutoCommit conn true)
                              (into (sorted-set) (map (comp long first))
                                    (tc/query conn (str "SELECT ID FROM " table)))
                              (finally (tc/close! conn))))
                       (catch Exception e
                         (if (< (System/currentTimeMillis) deadline) ::again (throw e))))]
            (if (= ::again r)
              (do (Thread/sleep 1000) (recur))
              r))))
      (finally
        (c/on-nodes test [node] (fn [_ _] (c/su (meh (cu/stop-daemon! pid)))))))))

(defn- restore-all!
  "Waits for the archive to hold the whole log, restores the latest points
  at once, and reads each."
  [test points]
  (let [node (first (:nodes test))]
    (with-admin test
      (fn [conn]
        (let [deadline (+ (System/currentTimeMillis) 120000)]
          (loop []
            (let [pending (some-> (first (tc/query conn "SELECT ARCHIVE_PENDING_BYTES FROM INFORMATION_SCHEMA.SERVER"))
                                  first tc/->long)]
              (when (and (some? pending) (pos? pending)
                         (< (System/currentTimeMillis) deadline))
                (Thread/sleep 1000)
                (recur)))))))
    (let [done (->> points
                    (mapv (fn [p] (future (get (c/on-nodes test [node] (fn [_ _] (restore! node p))) node))))
                    (mapv deref))]
      (mapv (fn [r]
              (if (:ok? r)
                (assoc r :ids (try (read-restored! test node (:point r))
                                   (catch Exception e (str "unread: " (.getMessage e)))))
                r))
            done))))

(defrecord Client [conn g]
  client/Client
  (open! [this test node] (assoc this :conn (tc/conn-state node)))

  (setup! [this test]
    (when-not (gate/ask! g test)
      (tc/create-tables!
        test [[table (str "CREATE TABLE " table " (ID INTEGER PRIMARY KEY)")]])
      (locking table
        (with-admin test
          (fn [c]
            (when-not (= archive-dir (some-> (first (tc/query c "SELECT SETTING_VALUE FROM INFORMATION_SCHEMA.SETTINGS WHERE SETTING_NAME = 'ARCHIVE.TARGET'"))
                                             first str str/trim))
              (tc/ddl! c (str "SET DATABASE ARCHIVE.TARGET = '" archive-dir "'"))
              (tc/ddl! c "SET DATABASE ARCHIVE.TIMEOUT_MS = 1000")
              (tc/ddl! c "SET DATABASE ARCHIVE.MODE = 'ON'")
              (tc/ddl! c (str "BACKUP DATABASE TO '" backup-dir "'"))))))))

  (invoke! [this test op]
    (or (gate/shut g op)
        (case (:f op)
          :insert  (let [id (swap! next-id inc)]
                     (tc/with-txn [c conn test (assoc op :value id) true]
                       (tc/execute! c (str "INSERT INTO " table " (ID) VALUES (?)") (int id))
                       id))
          :point   (let [p (str "P" (swap! next-point inc))]
                     (try (with-admin test (fn [c] (tc/ddl! c (str "CREATE RESTORE POINT " p))))
                          (swap! made conj p)
                          (assoc op :type :ok, :value p)
                          (catch Exception e
                            (assoc op :type :info, :value p, :error (tc/error-of :point e)))))
          :backup  (try (with-admin test (fn [c] (tc/ddl! c (str "BACKUP DATABASE TO '" backup-dir "'"))))
                        (assoc op :type :ok)
                        (catch Exception e
                          (assoc op :type :info, :error (tc/error-of :backup e))))
          :restore (assoc op :type :ok, :value (restore-all! test (:value op))))))

  (teardown! [this test])
  (close! [this test] (tc/drop-conn! conn)))

(defn checker
  []
  (reify checker/Checker
    (check [_ test history _]
      (let [ops     (h/client-ops history)
            points  (into {} (keep (fn [op] (when (and (= :point (:f op)) (= :ok (:type op)))
                                              [(:value op) op])))
                          ops)
            inserts (filter #(= :insert (:f %)) ops)
            restore (last (filter #(and (= :restore (:f %)) (= :ok (:type %))) ops))
            judged  (for [r (:value restore)
                          :let [pt   (get points (:point r))
                                inv  (:index (h/invocation history pt))
                                ids  (:ids r)
                                must (->> inserts
                                          (filter #(and (= :ok (:type %)) (< (:index %) inv)))
                                          (map :value))
                                ; Inserts asked for once the point was made.
                                after (->> inserts
                                           (filter #(and (not= :invoke (:type %))
                                                         (< (:index pt) (:index (h/invocation history %)))))
                                           (map :value)
                                           set)]]
                      (cond (not (:ok? r))     {:point (:point r), :failed (:output r)}
                            (not (set? ids))   {:point (:point r), :unread ids}
                            :else
                            (let [missing (remove ids must)
                                  extra   (filter after ids)]
                              {:point (:point r), :rows (count ids), :timeline (:timeline r)
                               :missing (vec (take 8 missing)), :past-the-point (vec (take 8 extra))})))
            bad     (filter #(or (:failed %) (:unread %) (seq (:missing %)) (seq (:past-the-point %)))
                            judged)
            lines   (keep :timeline (:value restore))
            shared  (into {} (filter (fn [[_ n]] (< 1 n)) (frequencies lines)))]
        {:valid?            (boolean (and (some? restore) (seq judged) (empty? bad) (empty? shared)))
         :restore-points    (count points)
         :restored          (vec judged)
         :wrong             (vec bad)
         :timelines-claimed-twice shared}))))

(defn workload
  [opts]
  (let [g (gate/gate {:statements ["CREATE RESTORE POINT JEPSEN_PROBE"]})]
    {:client          (Client. nil g)
     :generator       (fn [_ _]
                        (let [x (rand/double)]
                          (cond (< x 0.03)  {:f :point}
                                (< x 0.035) {:f :backup}
                                :else       {:f :insert})))
     :final-generator (gen/on-threads #{0}
                        (gen/once
                          (fn [test ctx]
                            ; The latest restore points made.
                            {:f :restore, :value (vec (take-last restores @made))})))
     :checker         (gate/checker g (checker))}))
