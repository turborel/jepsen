(ns jepsen.turborel.workload.storage-limit
  "A storage limit, which refuses changes cleanly before the disk fills.

  Each node starts with --storage-limit-setting at --storage-limit bytes,
  given in its configuration, as the setting is the node's. Clients insert rows of 2,000 characters into SL_ROWS, ten to a
  transaction, until the limit refuses them; read every row's ID; and now
  and then delete the oldest 500 rows, which frees room once a checkpoint
  has taken them. At the end the limit is raised fourfold on every node, in
  its configuration file read again on SIGHUP and by SET DATABASE, and an
  insert and a read must succeed.

  Now and then a client records the bytes each node's directory holds, in
  all and by file (:du), to show the cap holding on disk; the checker
  reports the most each node held, and of what.

  Checked: every node says it runs with the cap until it is raised;
  no acknowledged insert is lost but by a delete that may have
  run; inserts fail only for the limit (class 53), a lost connection, a
  rollback (class 40), a node not taking changes (class 25) or a session
  opened again, never for a full disk or an I/O error; reads succeed once
  the limit has refused a change; and the raised limit takes an insert.

  The workload needs the setting; without it, it is skipped."
  (:require [clojure.string :as str]
            [clojure.tools.logging :refer [info]]
            [jepsen [checker :as checker]
                    [client :as client]
                    [control :as c]
                    [generator :as gen]
                    [history :as h]
                    [random :as rand]]
            [jepsen.turborel [client :as tc]
                             [db :as db]
                             [gate :as gate]]))

(def table "SL_ROWS")
(def batch 10)
(def pad (apply str (repeat 2000 "x")))

(def next-id (atom 0))
(def freed-to
  "Rows below this ID may have been deleted."
  (atom 0))

(defn- raise!
  "Raises the limit to bytes on every node as the operator does: in each
  node's configuration file, which SIGHUP makes it read again, so a node
  that cannot open for want of room takes it with no session
  (doc/operator/03-databases.md), and, unless --no-raise-set, by SET
  DATABASE on the node, for one that serves. Returns each node's outcome:
  :ok once either took it."
  [test bytes]
  (into (sorted-map)
        (for [node (:nodes test)]
          (let [hup (try (c/on-nodes test [node]
                                     (fn [_ _]
                                       (c/su (c/exec :sed :-i (str "s/^MAX_BYTES = .*/MAX_BYTES = " bytes "/")
                                                     db/config-file)
                                             (db/signal! "HUP"))
                                       :ok))
                         (catch Exception e (.getMessage e)))
                sql (if (false? (:raise-set test))
                      :not-asked
                      (try (let [^java.sql.Connection c (tc/open! test (tc/node-url test node))]
                           (try (.setAutoCommit c true)
                                (tc/ddl! c (str "SET DATABASE " (:storage-limit-setting test) " = " bytes))
                                :ok
                                (finally (tc/close! c))))
                         (catch Exception e (tc/error-of :raise e))))]
            [node (if (or (= :ok sql) (= :ok (get hup node))) :ok {:sql sql, :sighup hup})]))))

(defn du
  "The bytes this node's directory holds, in all and by each entry of the
  database's directory and of its log, as the cap counts them: a map of
  :total and :entries, a path to its bytes."
  []
  (try
    (let [lines (c/su (c/exec :sh :-c
                              (str "du -sb " db/base-dir "; cd " db/data-dir
                                   " && du -sb -- * .[!.]* log/* 2>/dev/null; true")))
          rows  (keep (fn [l] (let [[b p] (str/split (str/trim l) #"\s+" 2)]
                                (when (and b p) [p (parse-long b)])))
                      (str/split-lines lines))]
      {:total   (second (first rows))
       :entries (into (sorted-map) (rest rows))})
    (catch Exception e {:error (.getMessage e)})))

(defn caps
  "The limit each node says it runs with: a map of node to its value and
  source in INFORMATION_SCHEMA.SETTINGS, or to why it could not be asked."
  [test]
  (into (sorted-map)
        (for [node (:nodes test)]
          [node (try (let [^java.sql.Connection c (tc/open! (assoc test :connect-timeout 2 :socket-timeout 3000)
                                                            (tc/node-url test node))]
                       (try (.setAutoCommit c true)
                            (let [[v src] (first (tc/query c (str "SELECT SETTING_VALUE, VALUE_SOURCE FROM INFORMATION_SCHEMA.SETTINGS"
                                                                  " WHERE SETTING_NAME = ?")
                                                           (:storage-limit-setting test)))]
                              {:value (some-> v str str/trim parse-long), :source (some-> src str str/trim)})
                            (finally (tc/close! c))))
                     (catch Exception e {:unasked (.getMessage e)}))])))

(defrecord Client [conn g]
  client/Client
  (open! [this test node] (assoc this :conn (tc/conn-state node)))

  (setup! [this test]
    (when-not (gate/ask! g test)
      (tc/create-tables!
        test [[table (str "CREATE TABLE " table " (ID INTEGER PRIMARY KEY, FILLER VARCHAR(2000) NOT NULL)")]])
      (locking table
        ; The settings each node runs with, as its memory is watched.
        (doseq [node (:nodes test)]
          (try (let [^java.sql.Connection c (tc/open! test (tc/node-url test node))]
                 (try (.setAutoCommit c true)
                      (info node "runs with"
                            (tc/query c (str "SELECT SETTING_NAME, SETTING_VALUE, VALUE_SOURCE FROM INFORMATION_SCHEMA.SETTINGS"
                                             " WHERE SETTING_NAME IN ('MEMORY.BUDGET_BYTES', 'STORAGE.POOL_BYTES', 'STORAGE.MAX_BYTES')")))
                      (finally (tc/close! c))))
               (catch Exception e (info node "settings unread:" (.getMessage e))))))))

  (invoke! [this test op]
    (or (gate/shut g op)
        (case (:f op)
          :insert (let [hi  (swap! next-id + batch)
                        ids (vec (range (- hi batch) hi))]
                    (tc/with-txn [c conn test (assoc op :value ids) true]
                      (doseq [id ids]
                        (tc/execute! c (str "INSERT INTO " table " (ID, FILLER) VALUES (?, ?)")
                                     (int id) (subs pad 0 (min (count pad) (:row-bytes test 2000)))))
                      ids))
          :read   (tc/with-txn [c conn test op false]
                    (into (sorted-set) (map (comp long first))
                          (tc/query c (str "SELECT ID FROM " table))))
          :free   (let [to (swap! freed-to + 500)]
                    (tc/with-txn [c conn test (assoc op :value to) true]
                      (tc/execute! c (str "DELETE FROM " table " WHERE ID < ?") (int to))
                      to))
          :du     (assoc op :type :ok, :value (c/on-nodes test (fn [_ _] (du))))
          :caps   (assoc op :type :ok, :value (caps test))
          :raise  (let [r (raise! test (* 4 (:storage-limit test)))
                        ok? (every? #{:ok} (vals r))]
                    ; Tried again a second later, not at once, while nodes are down.
                    (when-not ok? (Thread/sleep 1000))
                    (assoc op :type (if ok? :ok :info), :value r)))))

  (teardown! [this test])
  (close! [this test] (tc/drop-conn! conn)))

(defn clean?
  "Is an insert's refusal of SQLSTATE s one the limit, or the group's faults,
  explain?"
  [s]
  (or (nil? s)
      (some #(str/starts-with? s %) ["53" "08" "40" "25"])
      (contains? #{"TB911" "TB920"} s)))

(defn checker
  []
  (reify checker/Checker
    (check [_ test history _]
      (let [ops      (h/client-ops history)
            done     (remove #(= :invoke (:type %)) ops)
            inserts  (filter #(= :insert (:f %)) done)
            acked-ops (filter #(= :ok (:type %)) inserts)
            acked    (mapcat :value acked-ops)
            freed    (reduce max 0 (map :value (filter #(and (= :free (:f %))
                                                             (#{:ok :info} (:type %)))
                                                       done)))
            unclean  (remove #(clean? (:sqlstate (:error %)))
                             (filter #(#{:fail :info} (:type %)) inserts))
            limited  (first (filter #(some-> (:sqlstate (:error %)) (str/starts-with? "53"))
                                    inserts))
            reads    (filter #(and (= :read (:f %)) (= :ok (:type %))) done)
            after    (when limited (filter #(< (:index limited) (:index %)) reads))
            raise    (last (filter #(and (= :raise (:f %)) (= :ok (:type %))) done))
            raised   (when raise (filter #(and (= :ok (:type %)) (< (:index raise) (:index %)))
                                         inserts))
            final    (last reads)
            ; Of the inserts acknowledged before the final read began: one
            ; acknowledged after it may not be in it.
            lost     (when final
                       (let [begun (:index (h/invocation history final))]
                         (->> acked-ops
                              (filter #(< (:index %) begun))
                              (mapcat :value)
                              (remove #(or (< % freed) ((:value final) %))))))
            ; Before the raise was asked for, every node that answered
            ; runs with the cap its configuration gives.
            raise-at (or (some-> (first (filter #(= :raise (:f %)) ops)) :index) Long/MAX_VALUE)
            uncapped (->> done
                          (filter #(and (= :caps (:f %)) (< (:index %) raise-at)))
                          (mapcat (fn [op] (keep (fn [[n v]]
                                                   (when (and (contains? v :value)
                                                              (not= (:storage-limit test) (:value v)))
                                                     {:index (:index op), :node n, :cap v}))
                                                 (:value op)))))]
        {:valid?            (boolean
                              (and (some? final) (empty? lost) (empty? unclean)
                                   (empty? uncapped)
                                   (or (nil? limited) (seq after))
                                   (some? raise) (seq raised)))
         :nodes-without-the-cap (vec (take 8 uncapped))
         :uncapped-count    (count uncapped)
         :acknowledged-rows (count acked)
         :limit-refusals    (count (filter #(some-> (:sqlstate (:error %)) (str/starts-with? "53"))
                                           inserts))
         :reads-after-limit (count after)
         :raised-inserts    (count raised)
         :unclean-failures  (frequencies (map (comp :sqlstate :error) unclean))
         :unclean           (vec (take 8 unclean))
         :lost              (vec (take 16 lost))
         :most-on-disk      (->> (filter #(and (= :du (:f %)) (= :ok (:type %))) done)
                                 (mapcat (fn [op] (map (fn [[n v]] [n (assoc v :index (:index op))])
                                                       (:value op))))
                                 (filter (comp :total second))
                                 (group-by first)
                                 (map (fn [[n vs]] [n (apply max-key (comp :total second) vs)]))
                                 (map (fn [[n [_ v]]] [n v]))
                                 (into (sorted-map)))
         :cap               (:storage-limit test)}))))

(defn workload
  [opts]
  (let [g (gate/gate {:settings [(:storage-limit-setting opts)]})]
    ; A small pool, as the room a checkpoint keeps within the limit is
    ; twice the pool, and a small budget, as five nodes and the control
    ; node share one runner's memory, unless the options say otherwise.
    {:storage-max-bytes (:storage-limit opts)
     :pool-bytes      (or (:pool-bytes opts) (* 16 1024 1024))
     :budget-bytes    (or (:budget-bytes opts) (* 256 1024 1024))
     :client          (Client. nil g)
     :generator       (fn [_ _]
                        (let [x (rand/double)]
                          (cond (< x 0.01) {:f :caps}
                                (< x 0.03) {:f :du}
                                (< x 0.05) {:f :free}
                                (< x 0.75) {:f :insert}
                                :else      {:f :read})))
     :final-generator (gen/phases
                        (gen/on-threads #{0} (gen/until-ok (gen/repeat {:f :raise})))
                        (gen/until-ok (gen/repeat {:f :insert}))
                        (gen/until-ok (gen/repeat {:f :read})))
     :checker         (gate/checker g (checker))}))
