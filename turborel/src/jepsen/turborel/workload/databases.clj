(ns jepsen.turborel.workload.databases
  "Several databases served by one process, each isolated from the others.

  Each node serves two databases of its own beside its default, listed in
  SERVER.DATABASES: JEPSEN_A, and JEPSEN_B, whose STORAGE.MAX_BYTES is
  small. Clients of the test's first node transfer between and read the
  accounts of each, whose balances sum to a constant, and insert rows into
  each. Meanwhile JEPSEN_B is exhausted: rows of 2,000 characters are
  inserted into it until its cap refuses them, and large sorts run in it.
  Once, half way through, JEPSEN_B's recovery is made to fail: it is
  closed, its files are overwritten, and it is opened again, which must
  leave it FAILED.

  Checked, for each database: every read sums to the constant, and no
  acknowledged insert is lost. For JEPSEN_A: no operation fails for
  JEPSEN_B's cap (class 53), operations succeed while JEPSEN_B is exhausted
  and after it fails, and JEPSEN_A is OPEN at the end.

  The workload needs SERVER.DATABASES, and a driver that names a database
  as it connects; without them, it is skipped."
  (:require [clojure.string :as str]
            [jepsen [checker :as checker]
                    [client :as client]
                    [control :as c]
                    [generator :as gen]
                    [history :as h]
                    [random :as rand]]
            [jepsen.turborel [client :as tc]
                             [db :as db]
                             [gate :as gate]])
  (:import (java.sql Connection)))

(def kept "JEPSEN_A")
(def victim "JEPSEN_B")
(def names [kept victim])

(def victim-cap
  "JEPSEN_B's STORAGE.MAX_BYTES."
  (* 160 1024 1024))

(def side-databases
  "The databases served beside the default, each with its configuration.
  The victim's pool is small, as the room a checkpoint keeps within its cap
  is twice the pool and a segment of the log."
  {kept   nil
   victim (str "[STORAGE]\nMAX_BYTES = " victim-cap "\nPOOL_BYTES = 4_194_304\n")})

(def accounts 5)
(def balance 100)
(def total (* accounts balance))
(def pad (apply str (repeat 2000 "x")))

(def next-id (atom 0))

(def sort-query
  "A sort of every row the victim's ROWS_IN holds, against itself."
  (str "SELECT A.ID, B.ID FROM ROWS_IN A, ROWS_IN B"
       " ORDER BY A.FILLER, B.FILLER DESC FETCH FIRST 1 ROWS ONLY"))

(defn probe
  "Why the driver cannot connect to a database served beside the default,
  or nil."
  [test]
  (try (tc/close! (tc/open! test (tc/node-url test (first (:nodes test)) kept)))
       nil
       (catch Exception e
         (let [m (str (.getMessage e))]
           (when (re-find #"(?i)names no database|no path" m)
             (str "the driver names no database: " m))))))

(defn- with-default
  "Calls (f conn) on an autocommit connection to the first node's default
  database, connecting again for up to a minute while the node is down."
  [test f]
  (let [deadline (+ (System/currentTimeMillis) 60000)
        ^Connection c (loop []
                        (let [r (try (tc/open! test (tc/node-url test (first (:nodes test))))
                                     (catch Exception e
                                       (if (< (System/currentTimeMillis) deadline) ::again (throw e))))]
                          (if (= ::again r) (do (Thread/sleep 1000) (recur)) r)))]
    (try (.setAutoCommit c true) (f c)
         (finally (tc/close! c)))))

(defn- state-of
  [test d]
  (with-default test
    (fn [c] (some-> (first (tc/query c "SELECT STATE FROM INFORMATION_SCHEMA.DATABASES WHERE NAME = ?" d))
                    first str str/trim))))

(defn break!
  "Closes the victim, overwrites the start of each of its files on the first
  node but its configuration, and opens it again, which must fail and leave
  it FAILED."
  [test]
  (let [node (first (:nodes test))
        dir  (str db/side-dir "/" victim)]
    (with-default test (fn [c] (tc/ddl! c (str "CLOSE DATABASE " victim))))
    (c/on-nodes test [node]
                (fn [_ _]
                  (c/su (c/exec :find dir :-type :f :-size :+0 :-not :-name "turboreld.toml" :-exec
                                :dd "if=/dev/urandom" "of={}" "bs=4096" "count=2" "conv=notrunc"
                                "status=none" (c/lit "\\;")))))
    (let [opened (try (with-default test (fn [c] (tc/ddl! c (str "OPEN DATABASE " victim))))
                      :opened
                      (catch Exception e (tc/error-of :open e)))]
      {:open opened, :state (state-of test victim)})))

(defrecord Client [conns g]
  client/Client
  (open! [this test node]
    (assoc this :conns (into {} (map (fn [d] [d (tc/conn-state node d)]) names))))

  (setup! [this test]
    (when-not (gate/ask! g test)
      (locking names
        (doseq [d names]
          (let [^Connection c (tc/open! test (tc/node-url test (first (:nodes test)) d))]
            (try
              (.setAutoCommit c true)
              (when-not (tc/schema-exists? c tc/user)
                (tc/ddl! c (str "CREATE SCHEMA AUTHORIZATION " (str/upper-case tc/user))))
              (when-not (tc/table-exists? c "ACCTS")
                (tc/ddl! c "CREATE TABLE ACCTS (ID INTEGER PRIMARY KEY, BALANCE BIGINT NOT NULL)")
                (tc/ddl! c "CREATE TABLE ROWS_IN (ID INTEGER PRIMARY KEY, FILLER VARCHAR(2000) NOT NULL)")
                (doseq [i (range accounts)]
                  (tc/execute! c "INSERT INTO ACCTS VALUES (?, ?)" (int i) (long balance))))
              (finally (tc/close! c))))))))

  (invoke! [this test op]
    (or (gate/shut g op)
        (let [d      (:database op)
              holder (get conns d)]
          (case (:f op)
            :transfer (let [{:keys [from to amount]} (:value op)]
                        (tc/with-txn [c holder test op true]
                          (tc/execute! c "UPDATE ACCTS SET BALANCE = BALANCE - ? WHERE ID = ?"
                                       (long amount) (int from))
                          (tc/execute! c "UPDATE ACCTS SET BALANCE = BALANCE + ? WHERE ID = ?"
                                       (long amount) (int to))
                          (:value op)))
            :read     (tc/with-txn [c holder test op false]
                        (tc/result
                          (into (sorted-map)
                                (map (fn [[i b]] [(long i) (long b)]))
                                (tc/query c "SELECT ID, BALANCE FROM ACCTS"))
                          {:ids (into (sorted-set) (map (comp long first))
                                      (tc/query c "SELECT ID FROM ROWS_IN"))}))
            :insert   (let [id (swap! next-id inc)]
                        (tc/with-txn [c holder test (assoc op :value id) true]
                          (tc/execute! c "INSERT INTO ROWS_IN VALUES (?, ?)" (int id) pad)
                          id))
            :sort     (tc/with-txn [c holder test op false]
                        (tc/query c sort-query)
                        :sorted)
            :break    (try (assoc op :type :ok, :value (break! test))
                           (catch Exception e
                             (assoc op :type :info, :error (tc/error-of :break e))))
            :state    (try (assoc op :type :ok, :value (state-of test d))
                           (catch Exception e
                             (assoc op :type :fail, :error (tc/error-of :state e))))))))

  (teardown! [this test])
  (close! [this test] (run! tc/drop-conn! (vals conns))))

(defn checker
  []
  (reify checker/Checker
    (check [_ test history _]
      (let [ops      (remove #(= :invoke (:type %)) (h/client-ops history))
            of       (fn [d] (filter #(= d (:database %)) ops))
            ; The victim's exhausting ops, its inserts and sorts.
            spans    (->> (of victim)
                          (filter #(#{:insert :sort} (:f %)))
                          (map (fn [op] [(:index (h/invocation history op)) (:index op)])))
            during?  (fn [op] (some (fn [[a b]] (< a (:index op) b)) spans))
            broken   (first (filter #(= :break (:f %)) ops))
            reads    (fn [d] (filter #(and (= :read (:f %)) (= :ok (:type %))) (of d)))
            bad-sum  (into {} (for [d names
                                    :let [bad (remove #(= total (reduce + (vals (:value %)))) (reads d))]
                                    :when (seq bad)]
                                [d (vec (take 4 bad))]))
            ; The victim's rows go with its files once it is broken.
            lost     (into {} (for [d names
                                    :when (not (and (= d victim) broken))
                                    :let [final (last (reads d))
                                          begun (when final (:index (h/invocation history final)))
                                          ; Of the inserts acknowledged before the final read began.
                                          gone  (when final
                                                  (->> (filter #(and (= :insert (:f %)) (= :ok (:type %))
                                                                     (< (:index %) begun))
                                                               (of d))
                                                       (map :value)
                                                       (remove (:ids final))))]
                                    :when (seq gone)]
                                [d (vec (take 8 gone))]))
            kept-ops (of kept)
            leaked   (filter #(some-> (:sqlstate (:error %)) (str/starts-with? "53")) kept-ops)
            served-during (count (filter #(and (= :ok (:type %)) (during? %)) kept-ops))
            served-after  (when broken
                            (count (filter #(and (= :ok (:type %)) (< (:index broken) (:index %))
                                                 (#{:read :transfer :insert} (:f %)))
                                           kept-ops)))
            final-state (:value (last (filter #(and (= :state (:f %)) (= :ok (:type %))) kept-ops)))]
        {:valid?           (boolean
                             (and (empty? bad-sum) (empty? lost) (empty? leaked)
                                  (pos? served-during)
                                  (or (nil? broken) (pos? served-after))
                                  (= "OPEN" final-state)))
         :wrong-totals     bad-sum
         :lost             lost
         :victim-refused   (frequencies (keep (comp :sqlstate :error) (of victim)))
         :victim-broken    (:value broken)
         :kept-refused-for-the-cap (vec (take 8 leaked))
         :kept-served-while-exhausted served-during
         :kept-served-after-broken served-after
         :kept-final-state final-state}))))

(defn workload
  [opts]
  (let [g    (gate/gate {:settings ["SERVER.DATABASES"]
                         :probe    probe})
        half (quot (:time-limit opts 60) 2)]
    {:side-databases  side-databases
     :client          (Client. nil g)
     :generator       (gen/any
                        (gen/on-threads #{0}
                          [(gen/sleep half) {:f :break, :database victim}])
                        (gen/on-threads (complement #{0})
                          (fn [_ _]
                            (let [d (rand/nth names)
                                  x (rand/double)]
                              (cond (< x 0.25) {:f :insert, :database victim}
                                    (< x 0.30) {:f :sort, :database victim}
                                    (< x 0.45) {:f :insert, :database kept}
                                    (< x 0.75) {:f :transfer, :database d
                                                :value {:from (rand/long accounts)
                                                        :to (rand/long accounts)
                                                        :amount (inc (rand/long 5))}}
                                    :else      {:f :read, :database d})))))
     :final-generator (gen/phases
                        (gen/on-threads #{0} (gen/until-ok (gen/repeat {:f :state, :database kept})))
                        (gen/each-thread
                          (gen/until-ok (gen/repeat {:f :read, :database kept}))))
     :checker         (gate/checker g (checker))}))
