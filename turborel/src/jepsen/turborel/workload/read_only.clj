(ns jepsen.turborel.workload.read-only
  "The operator's read-only switch, applied across the group.

  Clients insert unique rows into RO_ROWS and read them all, on the primary,
  while now and then one turns the switch on or off, by SET DATABASE of
  --read-only-setting on the primary. Between a switch turned on and the
  next switch begun, no insert may be acknowledged, whichever member is
  primary by then, and reads go on; each read records the session's
  SERVER_READ_ONLY. At the end the switch is turned off, and a final read
  must hold every acknowledged insert.

  The workload needs the setting; without it, it is skipped."
  (:require [clojure.string :as str]
            [jepsen [checker :as checker]
                    [client :as client]
                    [generator :as gen]
                    [history :as h]
                    [random :as rand]]
            [jepsen.turborel [client :as tc]
                             [gate :as gate]])
  (:import (com.turborel.jdbc TurborelConnection)
           (java.sql Connection)))

(def table "RO_ROWS")

(def next-id (atom 0))

(defn- status
  "The session's SERVER_READ_ONLY, or nil."
  [^Connection c]
  (try (.sessionStatus ^TurborelConnection (.unwrap c TurborelConnection) "SERVER_READ_ONLY")
       (catch Exception _ nil)))

(defn- switch!
  "Sets the switch on the node that says it is primary, asking each node by
  its own address, as a node of a database held read only takes no change
  and so is never the one target=read-write keeps."
  [test op]
  (let [on? (:value op)
        sent (volatile! false)]
    (try
      (loop [[node & more] (rand/shuffle (:nodes test))]
        (if-not node
          (assoc op :type :fail, :error :no-primary)
          (let [r (try (let [^Connection c (tc/open! test (tc/node-url test node))]
                         (try (.setAutoCommit c true)
                              (when (= "PRIMARY" (:role (tc/role c)))
                                (vreset! sent true)
                                (tc/ddl! c (str "SET DATABASE " (:read-only-setting test) " = "
                                                (if on? "'ON'" "'OFF'")))
                                :done)
                              (finally (tc/close! c))))
                       (catch Throwable t
                         (if @sent (throw t) nil)))]
            (if r
              (assoc op :type :ok, :node node)
              (recur more)))))
      (catch Throwable t
        (let [s (tc/sql-state t)]
          (assoc op
                 :type (if (and s (some #(str/starts-with? s %) ["42" "22"])) :fail :info)
                 :error (tc/error-of :switch t)))))))

(defrecord Client [conn g]
  client/Client
  (open! [this test node] (assoc this :conn (tc/conn-state node)))

  (setup! [this test]
    (when-not (gate/ask! g test)
      (tc/create-tables!
        test [[table (str "CREATE TABLE " table " (ID INTEGER PRIMARY KEY)")]])))

  (invoke! [this test op]
    (or (gate/shut g op)
        (case (:f op)
          :insert (let [id (swap! next-id inc)]
                    (tc/with-txn [c conn test (assoc op :value id) true]
                      (tc/execute! c (str "INSERT INTO " table " (ID) VALUES (?)") (int id))
                      id))
          :read   (tc/with-txn [c conn test op false]
                    (tc/result (into (sorted-set)
                                     (map (comp long first))
                                     (tc/query c (str "SELECT ID FROM " table)))
                               {:read-only (status c)}))
          :switch (switch! test op))))

  (teardown! [this test])
  (close! [this test] (tc/drop-conn! conn)))

(defn windows
  "The spans of history indices in which the switch was surely on: from the
  completion of a switch on to the invocation of the next switch. A switch
  on that overlapped another switch in time opens no span, as either may
  have taken effect last; nor does one after a switch whose outcome is
  unknown (:info), which may take effect at any time after."
  [history]
  (let [sw    (filter #(= :switch (:f %)) (h/client-ops history))
        done  (filter #(not= :invoke (:type %)) sw)
        span  (fn [op] [(:index (h/invocation history op)) (:index op)])
        spans (map span done)
        unknown (keep #(when (= :info (:type %)) (first (span %))) done)]
    (->> (partition-all 2 1 done)
         (keep (fn [[op nxt]]
                 (let [[a b] (span op)]
                   (when (and (= :ok (:type op)) (true? (:value op))
                              ; No other switch overlapped this one.
                              (not-any? (fn [[c d]] (and (not= [c d] [a b]) (< c b) (< a d)))
                                        spans)
                              ; No switch of unknown outcome began before it.
                              (not-any? #(< % b) unknown))
                     [b (if nxt
                          (first (span nxt))
                          Long/MAX_VALUE)])))))))

(defn checker
  []
  (reify checker/Checker
    (check [_ test history _]
      (let [ws      (windows history)
            inside? (fn [op] (let [i (:index (h/invocation history op))]
                               (some (fn [[a b]] (and (< a i) (< (:index op) b))) ws)))
            ops     (h/client-ops history)
            inserts (filter #(and (= :insert (:f %)) (= :ok (:type %))) ops)
            written (filter inside? inserts)
            reads   (filter #(and (= :read (:f %)) (= :ok (:type %))) ops)
            final   (last reads)
            ; Of the inserts acknowledged before the final read began.
            lost    (when final
                      (let [begun (:index (h/invocation history final))]
                        (->> inserts
                             (filter #(< (:index %) begun))
                             (map :value)
                             (remove (:value final)))))
            in-reads (filter inside? reads)]
        {:valid?                (boolean (and (some? final) (empty? written) (empty? lost)))
         :read-only-windows     (count ws)
         :written-while-read-only (vec (take 8 written))
         :reads-while-read-only (count in-reads)
         :status-while-read-only (frequencies (map :read-only in-reads))
         :refused-inserts       (->> ops
                                     (filter #(and (= :insert (:f %)) (= :fail (:type %))))
                                     (map (comp :sqlstate :error))
                                     frequencies)
         :acknowledged          (count inserts)
         :lost                  (vec (take 16 lost))}))))

(defn workload
  [opts]
  (let [g  (gate/gate {:settings [(:read-only-setting opts)]})
        on (atom false)]
    ; While the switch is on no node takes changes, so clients connect to
    ; any node, and a transaction is refused on a backup by the role check.
    {:target          "any"
     :client          (Client. nil g)
     :generator       (fn [_ _]
                        (let [x (rand/double)]
                          (cond (< x 0.02) {:f :switch, :value (swap! on not)}
                                (< x 0.6)  {:f :insert}
                                :else      {:f :read})))
     :final-generator (gen/phases
                        (gen/until-ok (gen/repeat {:f :switch, :value false}))
                        (gen/until-ok (gen/repeat {:f :read})))
     :checker         (gate/checker g (checker))}))
