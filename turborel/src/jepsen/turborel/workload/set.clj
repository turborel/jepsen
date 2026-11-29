(ns jepsen.turborel.workload.set
  "A set of integers, each a row of SET_ELEMENTS, added to one at a time.

  set:      adds only, then a final read once every fault is healed, checked
            by jepsen.checker/set: every acknowledged add is read, and nothing
            read was never added.
  set-full: adds and reads all through the run, checked by
            jepsen.checker/set-full, linearizable: once an add is known, every
            read that begins after must see it, and no element is lost."
  (:require [jepsen [checker :as checker]
                    [client :as client]
                    [generator :as gen]]
            [jepsen.turborel.sql :as sql]))

(def table "SET_ELEMENTS")

(defrecord Client [conn]
  client/Client
  (open! [this test node] (assoc this :conn (sql/conn-state node)))

  (setup! [this test]
    (sql/create-tables!
      test [[table (str "CREATE TABLE " table " (V INTEGER PRIMARY KEY)")]]))

  (invoke! [this test op]
    (case (:f op)
      :add  (sql/with-txn [c conn test op true]
              (sql/execute! c (str "INSERT INTO " table " (V) VALUES (?)") (int (:value op)))
              (:value op))
      :read (sql/with-txn [c conn test op false]
              (into (sorted-set)
                    (map (comp long first))
                    (sql/query c (str "SELECT V FROM " table))))))

  (teardown! [this test])
  (close! [this test] (sql/drop-conn! conn)))

(defn adds
  []
  (map (fn [x] {:f :add, :value x}) (range)))

(defn workload
  [opts]
  {:client          (Client. nil)
   :generator       (adds)
   :final-generator (gen/until-ok (gen/repeat {:f :read}))
   :checker         (checker/set)})

(defn full-workload
  [opts]
  {:client          (Client. nil)
   :generator       (gen/mix [(adds) (gen/repeat {:f :read})])
   :final-generator (gen/until-ok (gen/repeat {:f :read}))
   :checker         (checker/set-full {:linearizable? true})})
