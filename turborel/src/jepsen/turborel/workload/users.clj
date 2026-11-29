(ns jepsen.turborel.workload.users
  "Users and grants, which the catalog keeps, survive kills, lost writes and
  a node's database opened again. Operations:

  - :create makes a user U<n> on the primary, by CREATE USER, which is made
    at once, apart from any transaction; then GRANT SELECT ON USERS_PROBE to
    it.
  - :list asks one node, by its own address, whatever its role, for the users
    it knows (INFORMATION_SCHEMA.USERS), as the suite's user.
  - :login logs in to one node as a user made before, and reads USERS_PROBE
    as that user.

  The final phase, every fault healed, waits up to a minute for each node to
  list every user made (:await-all, which reports how long it waited), then
  logs in to each node as a sample of the users made and granted, one op at
  a time.

  Checked: at the end every node lists every user whose CREATE USER was
  acknowledged, and takes a login of each user sampled whose GRANT was too;
  and a primary never forgets a user it listed. A backup whose database is opened again recovers from its last
  checkpoint alone and takes the rest from the group (see RULES.md D57), so
  until it catches up it lists fewer users than it did, and refuses their
  logins: those are counted, by node and role, not failed."
  (:require [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
            [jepsen [checker :as checker]
                    [client :as client]
                    [generator :as gen]
                    [history :as h]
                    [random :as rand]]
            [jepsen.turborel.sql :as sql])
  (:import (java.sql Connection SQLException)))

(def probe "USERS_PROBE")

(defn user-name [n] (str "U" n))
(defn user-password [n] (str "pw-" n))

(def created
  "The numbers of the users whose CREATE USER was acknowledged."
  (atom (sorted-set)))

(def granted
  "The numbers of the users whose CREATE USER and GRANT were both
  acknowledged: those a login must succeed as."
  (atom (sorted-set)))

(def next-user (atom 0))

(def final-sample
  "How many users the final phase logs in as on each node: the latest made,
  and as many more drawn at random. Each login is a PBKDF2 of
  SERVER.PASSWORD_ITERATIONS, so every user on every node would take
  minutes, and its load alone keeps a small group changing views."
  20)

(defn- with-conn
  "Calls (f conn) on a new autocommit connection, closed after."
  [test url f]
  (let [^Connection c (sql/open! test url)]
    (try (.setAutoCommit c true)
         (f c)
         (finally (sql/close! c)))))

(defn definite?
  "Did a failure of a statement made at once certainly leave it unmade? A
  refusal of its own (a syntax rule, a privilege, a duplicate, a node not
  taking changes) did; a lost connection or a timeout may not have."
  [^Throwable t]
  (let [s (sql/sql-state t)]
    (boolean (and s (some #(str/starts-with? s %) ["42" "23" "25" "28" "40"])))))

(defn- create!
  [test op]
  (let [n (swap! next-user inc)
        u (user-name n)
        op (assoc op :value {:user u, :n n})
        connected (volatile! false)]
    (try
      (with-conn test (sql/group-url test)
        (fn [c]
          (vreset! connected true)
          (let [r (sql/role c)]
            (when-not (= "PRIMARY" (:role r))
              (throw (ex-info "not the primary" {:role r})))
            (sql/ddl! c (str "CREATE USER " u " PASSWORD '" (user-password n) "'"))
            (swap! created conj n)
            (sql/ddl! c (str "GRANT SELECT ON " probe " TO " u))
            (swap! granted conj n)
            (assoc op :type :ok, :member (:member r)))))
      (catch clojure.lang.ExceptionInfo e
        (assoc op :type :fail, :error {:not-primary (:role (ex-data e))}))
      (catch Throwable t
        (let [made? (contains? @created n)]
          (assoc op
                 :type  (cond made?          :info   ; the user is made; the grant is in doubt
                              (not @connected) :fail ; nothing was sent
                              (definite? t)  :fail
                              :else          :info)
                 :error (sql/error-of (if made? :grant :create) t)))))))

(defn- list!
  [test op]
  (let [node (:node (:value op))]
    (try
      (with-conn test (sql/node-url test node)
        (fn [c]
          (let [r (sql/role c)
                us (->> (sql/query c "SELECT USER_NAME FROM INFORMATION_SCHEMA.USERS")
                        (map (comp str/trim str first))
                        (into (sorted-set)))]
            (assoc op :type :ok
                   :value (assoc (:value op) :users us :role (:role r) :member (:member r))))))
      (catch Throwable t
        (assoc op :type :fail, :error (sql/error-of :list t))))))

(defn- login!
  [test node n]
  (try
    (with-conn (assoc test :login [(user-name n) (user-password n)])
               (sql/node-url test node)
      (fn [c]
        (sql/query c (str "SELECT COUNT(*) FROM " sql/user "." probe))
        :ok))
    (catch Throwable t
      (sql/error-of :login t))))

(defrecord Client [node]
  client/Client
  (open! [this test node] (assoc this :node node))

  (setup! [this test]
    (sql/create-tables!
      test [[probe (str "CREATE TABLE " probe " (X INTEGER PRIMARY KEY)")]]))

  (invoke! [this test op]
    (case (:f op)
      :create (create! test op)
      :list   (list! test op)
      :login  (let [{:keys [node n]} (:value op)]
                (if-not n
                  (assoc op :type :fail, :error :no-user-yet)
                  (let [r (login! test node n)]
                    (if (= :ok r)
                      (assoc op :type :ok)
                      (assoc op :type :fail, :error r)))))
      :await-all (let [node     (:node (:value op))
                       deadline (+ (System/currentTimeMillis) 60000)
                       want     (set (map user-name @created))
                       t0       (System/currentTimeMillis)]
                   ; Lists the node's users until it has every acknowledged
                   ; one, or a minute passes: lag, told apart from loss.
                   (loop []
                     (let [r (list! test (assoc op :value {:node node}))
                           us (:users (:value r))
                           missing (when us (sort (remove us want)))]
                       (cond (and us (empty? missing))
                             (assoc r :f :await-all
                                    :value (assoc (:value r) :waited-ms (- (System/currentTimeMillis) t0)))

                             (< (System/currentTimeMillis) deadline)
                             (do (Thread/sleep 500) (recur))

                             :else
                             (assoc op :type :fail
                                    :value {:node node, :missing (vec (take 64 missing))
                                            :missing-count (count missing)
                                            :error (:error r)})))))
      :login-all (let [node (:node (:value op))
                       all  (vec @granted)
                       ns   (distinct (concat (take-last (quot final-sample 2) all)
                                              (take (quot final-sample 2) (rand/shuffle all))))
                       rs   (into (sorted-map)
                                  (map (fn [n] [(user-name n) (login! test node n)]))
                                  ns)
                       bad  (into (sorted-map) (remove (comp #{:ok} val) rs))]
                   (assoc op :type (if (empty? bad) :ok :fail)
                          :value (assoc (:value op) :tried (count rs) :refused bad)))))

  (teardown! [this test])
  (close! [this test]))

(defn generator
  [test]
  (gen/mix [(gen/repeat {:f :create})
            (fn [test _] {:f :list, :value {:node (rand/nth (:nodes test))}})
            (fn [test _] (if (rand/bool 0.2)
                           {:f :login, :value {:node (rand/nth (:nodes test))
                                               :n    (when-let [s (seq @granted)]
                                                       (rand/nth (vec s)))}}
                           {:f :list, :value {:node (rand/nth (:nodes test))}}))]))

(defn final-generator
  "Waits for each node to list every acknowledged user, then logs in to each
  as a sample of them, one op at a time, on one thread."
  [test]
  (gen/on-threads #{0}
    (concat
      (map (fn [node] {:f :await-all, :value {:node node}}) (:nodes test))
      (map (fn [node] {:f :login-all, :value {:node node}}) (:nodes test)))))

(defn checker
  []
  (reify checker/Checker
    (check [_ test history _]
      (let [ops     (h/client-ops history)
            acked   (->> ops
                         (filter #(and (= :create (:f %)) (= :ok (:type %))))
                         (map (comp :user :value))
                         set)
            lists   (filter #(and (= :list (:f %)) (= :ok (:type %))) ops)
            ; A user a node listed, then did not list later.
            forgot  (->> lists
                         (group-by (comp :node :value))
                         (mapcat (fn [[node ls]]
                                   (loop [ls (sort-by :index ls), seen #{}, out []]
                                     (if-let [l (first ls)]
                                       (let [us   (:users (:value l))
                                             gone (remove us seen)]
                                         (recur (next ls) (into seen us)
                                                (cond-> out
                                                  (seq gone)
                                                  (conj {:node node, :index (:index l)
                                                         :role (:role (:value l))
                                                         :forgotten (vec (sort gone))}))))
                                       out))))
                         vec)
            awaits  (->> ops
                         (filter #(and (= :await-all (:f %)) (not= :invoke (:type %))))
                         (group-by (comp :node :value))
                         (map (fn [[node as]] [node (last (sort-by :index as))]))
                         (into (sorted-map)))
            ; A node that never listed every acknowledged user within a
            ; minute of the final phase: missing, as far as the test can
            ; tell; one that did took :waited-ms to catch up.
            missing (->> awaits
                         (keep (fn [[node a]]
                                 (when-not (= :ok (:type a))
                                   [node (select-keys (:value a) [:missing-count :missing :error])])))
                         (into (sorted-map)))
            caught-up (->> awaits
                           (keep (fn [[node a]]
                                   (when (= :ok (:type a)) [node (:waited-ms (:value a))])))
                           (into (sorted-map)))
            nodes-unlisted (remove (set (keys awaits)) (:nodes test))
            logins-all (filter #(= :login-all (:f %)) ops)
            refused-final (->> logins-all
                               (group-by (comp :node :value))
                               (keep (fn [[node ls]]
                                       (let [l (last (sort-by :index ls))]
                                         (when-not (= :ok (:type l))
                                           [node (:refused (:value l))]))))
                               (into (sorted-map)))
            run-refusals (->> ops
                              (filter #(and (= :login (:f %)) (= :fail (:type %))
                                            (map? (:error %))))
                              (map (fn [op] [(:node (:value op)) (:sqlstate (:error op))]))
                              frequencies)]
        {:valid?            (and (not-any? #(= "PRIMARY" (:role %)) forgot)
                                 (empty? missing)
                                 (empty? refused-final) (empty? nodes-unlisted))
         :acknowledged      (count acked)
         :forgotten-by-primary (vec (take 32 (filter #(= "PRIMARY" (:role %)) forgot)))
         :forgotten         (vec (take 32 forgot))
         :forgotten-count   (frequencies (map (juxt :node :role) forgot))
         :missing-at-end    missing
         :catch-up-ms       caught-up
         :nodes-never-listed (vec nodes-unlisted)
         :refused-at-end    refused-final
         :login-refusals-during-run run-refusals}))))

(defn workload
  [opts]
  {:client          (Client. nil)
   :generator       (generator opts)
   :final-generator (final-generator opts)
   :checker         (checker)})
