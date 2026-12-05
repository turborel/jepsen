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

  With --hold-sessions, each client keeps its session for its CREATE USERs,
  made to the group, so on the primary, until a statement fails. Statements
  of a primary's session are then in flight as it is deposed and its
  database opened again in place, which the nemesis fault depose aims at.

  The final phase, every fault healed, waits for each node to list every
  user made (:await-all, which reports how long it waited): up to a minute
  for the users acknowledged, and 20 seconds more for those only listed by
  some node. Then it logs in to each node as a sample of the users made and
  granted, one op at a time.

  Checked: at the end every node lists every user whose CREATE USER was
  acknowledged or that any node listed, and takes a login of each user
  sampled whose GRANT was too; no user is listed by one node alone; and a
  node, primary or backup, never forgets a user it listed. Refused logins
  during the run are counted, by node and role."
  (:require [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
            [jepsen [checker :as checker]
                    [client :as client]
                    [generator :as gen]
                    [history :as h]
                    [random :as rand]]
            [jepsen.turborel.client :as tc])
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

(def listed
  "The names of the users any node has listed."
  (atom #{}))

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
  (let [^Connection c (tc/open! test url)]
    (try (.setAutoCommit c true)
         (f c)
         (finally (tc/close! c)))))

(defn definite?
  "Did a failure of a statement made at once certainly leave it unmade? A
  refusal of its own (a syntax rule, a privilege, a duplicate, a node not
  taking changes) did; a lost connection or a timeout may not have."
  [^Throwable t]
  (let [s (tc/sql-state t)]
    (boolean (and s (some #(str/starts-with? s %) ["42" "23" "25" "28" "40"])))))

(defn- create!
  [test op]
  (let [n (swap! next-user inc)
        u (user-name n)
        op (assoc op :value {:user u, :n n})
        connected (volatile! false)]
    (try
      (with-conn test (tc/group-url test)
        (fn [c]
          (vreset! connected true)
          (let [r (tc/role c)]
            (when-not (= "PRIMARY" (:role r))
              (throw (ex-info "not the primary" {:role r})))
            (tc/ddl! c (str "CREATE USER " u " PASSWORD '" (user-password n) "'"))
            (swap! created conj n)
            (tc/ddl! c (str "GRANT SELECT ON " probe " TO " u))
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
                 :error (tc/error-of (if made? :grant :create) t)))))))

(defn- create-held!
  "As create!, on the client's held session, dropped after any failure so
  the next connects to the group again."
  [holder test op]
  (let [n (swap! next-user inc)
        u (user-name n)
        op (assoc op :value {:user u, :n n})
        sent (volatile! false)]
    (try
      (let [fresh? (nil? @holder)
            ^Connection c (tc/conn! holder test)]
        (when fresh? (.setAutoCommit c true))
        (vreset! sent true)
        (tc/ddl! c (str "CREATE USER " u " PASSWORD '" (user-password n) "'"))
        (swap! created conj n)
        (tc/ddl! c (str "GRANT SELECT ON " probe " TO " u))
        (swap! granted conj n)
        (assoc op :type :ok))
      (catch Throwable t
        (tc/drop-conn! holder)
        (let [made? (contains? @created n)]
          (assoc op
                 :type  (cond made?          :info
                              (not @sent)    :fail
                              (definite? t)  :fail
                              :else          :info)
                 :error (tc/error-of (if made? :grant :create) t)))))))

(defn- list!
  [test op]
  (let [node (:node (:value op))]
    (try
      (with-conn test (tc/node-url test node)
        (fn [c]
          (let [r (tc/role c)
                us (->> (tc/query c "SELECT USER_NAME FROM INFORMATION_SCHEMA.USERS")
                        (map (comp str/trim str first))
                        (into (sorted-set)))]
            (swap! listed into (remove #{(str/upper-case tc/user)} us))
            (assoc op :type :ok
                   :value (assoc (:value op) :users us :role (:role r) :member (:member r))))))
      (catch Throwable t
        (assoc op :type :fail, :error (tc/error-of :list t))))))

(defn- login!
  [test node n]
  (try
    (with-conn (assoc test :login [(user-name n) (user-password n)])
               (tc/node-url test node)
      (fn [c]
        (tc/query c (str "SELECT COUNT(*) FROM " tc/user "." probe))
        :ok))
    (catch Throwable t
      (tc/error-of :login t))))

(defrecord Client [node holder]
  client/Client
  (open! [this test node] (assoc this :node node, :holder (tc/conn-state)))

  (setup! [this test]
    (tc/create-tables!
      test [[probe (str "CREATE TABLE " probe " (X INTEGER PRIMARY KEY)")]]))

  (invoke! [this test op]
    (case (:f op)
      :create (if (:hold-sessions test)
                (create-held! holder test op)
                (create! test op))
      :list   (list! test op)
      :login  (let [{:keys [node n]} (:value op)]
                (if-not n
                  (assoc op :type :fail, :error :no-user-yet)
                  (let [r (login! test node n)]
                    (if (= :ok r)
                      (assoc op :type :ok)
                      (assoc op :type :fail, :error r)))))
      :await-all (let [node     (:node (:value op))
                       t0       (System/currentTimeMillis)
                       deadline (+ t0 60000)
                       want     (set (map user-name @created))]
                   ; Lists the node's users until it has every acknowledged
                   ; one, or a minute passes: lag, told apart from loss. Users
                   ; some node listed but none acknowledged are waited for 20
                   ; seconds past the acknowledged.
                   (loop [had-acked nil]
                     (let [r (list! test (assoc op :value {:node node}))
                           us (:users (:value r))
                           missing (when us (sort (remove us (into want @listed))))
                           acked?  (and us (not-any? want missing))
                           had-acked (or had-acked (when acked? (System/currentTimeMillis)))]
                       (cond (and us (empty? missing))
                             (assoc r :f :await-all
                                    :value (assoc (:value r) :waited-ms (- (System/currentTimeMillis) t0)))

                             (and (< (System/currentTimeMillis) deadline)
                                  (or (nil? had-acked)
                                      (< (System/currentTimeMillis) (+ had-acked 20000))))
                             (do (Thread/sleep 500) (recur had-acked))

                             :else
                             (assoc op :type :fail
                                    :value {:node node, :users us
                                            :missing (vec (take 64 missing))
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
  (close! [this test] (tc/drop-conn! holder)))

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
            ; A user a node listed in a list that completed before a later
            ; list on the node began, which did not list it. Lists that
            ; overlap in time are not ordered.
            forgot  (->> lists
                         (group-by (comp :node :value))
                         (mapcat (fn [[node ls]]
                                   (let [ls (vec (sort-by :index ls))]
                                     (keep (fn [l]
                                             (let [begun (:index (or (try (h/invocation history l)
                                                                     (catch Exception _ nil))
                                                                   l))
                                                   seen  (into #{} (comp (filter #(< (:index %) begun))
                                                                         (mapcat (comp :users :value)))
                                                               ls)
                                                   gone  (remove (:users (:value l)) seen)]
                                               (when (seq gone)
                                                 {:node node, :index (:index l)
                                                  :role (:role (:value l))
                                                  :forgotten (vec (sort gone))})))
                                           ls))))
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
            ; Each user, by the nodes that ever listed it.
            holders (->> ops
                         (filter #(and (#{:list :await-all} (:f %))
                                       (#{:ok :fail} (:type %))))
                         (reduce (fn [m op]
                                   (let [node (:node (:value op))]
                                     (reduce #(update %1 %2 (fnil conj #{}) node)
                                             m (:users (:value op)))))
                                 {}))
            alone   (->> holders
                         (keep (fn [[u ns]]
                                 (when (and (= 1 (count ns)) (< 1 (count (:nodes test))))
                                   [u (first ns)])))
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
        {:valid?            (and (empty? forgot)
                                 (empty? missing) (empty? alone)
                                 (empty? refused-final) (empty? nodes-unlisted))
         :acknowledged      (count acked)
         :forgotten-by-primary (vec (take 32 (filter #(= "PRIMARY" (:role %)) forgot)))
         :forgotten         (vec (take 32 forgot))
         :forgotten-count   (frequencies (map (juxt :node :role) forgot))
         :missing-at-end    missing
         :on-one-node-alone alone
         :catch-up-ms       caught-up
         :nodes-never-listed (vec nodes-unlisted)
         :refused-at-end    refused-final
         :login-refusals-during-run run-refusals}))))

(defn workload
  [opts]
  {:client          (Client. nil nil)
   :generator       (generator opts)
   :final-generator (final-generator opts)
   :checker         (checker)})
