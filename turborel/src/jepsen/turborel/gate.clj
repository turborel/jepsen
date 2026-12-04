(ns jepsen.turborel.gate
  "Workloads and faults of features Turborel or its driver may not have.
  Each names what it needs, settings and statements the server must
  recognize or a probe of its own, and asks once, as its clients set up or
  the fault is first injected. Without them each operation completes at
  once, unperformed, as :ok with :skipped saying why, so final phases end;
  the workload's checker reports the test skipped and valid."
  (:require [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
            [jepsen.checker :as checker]
            [jepsen.turborel.client :as tc])
  (:import (java.sql Connection SQLException)))

(defn- setting?
  [conn name]
  (seq (tc/query conn "SELECT SETTING_NAME FROM INFORMATION_SCHEMA.SETTINGS WHERE SETTING_NAME = ?"
                 (str/upper-case name))))

(defn- recognized?
  "Does the server parse sql? It is prepared, never run: a syntax error
  (SQLCODE -101 or -102) says no."
  [^Connection conn sql]
  (try (.close (.prepareStatement conn sql)) true
       (catch SQLException e
         (not (#{-101 -102} (.getErrorCode e))))))

(defn missing
  "What of need the group lacks, as a sentence, or nil if it has it all.
  need is a map of :settings, :statements, and :probe, a function of the
  test giving a reason it cannot run, or nil."
  [test need]
  (tc/with-admin-conn
    test 180000
    (fn [conn]
      (let [gaps (concat
                   (for [s (:settings need) :when (not (setting? conn s))]
                     (str "no setting " s))
                   (for [s (:statements need) :when (not (recognized? conn s))]
                     (str "no statement " s))
                   (when-let [p (:probe need)]
                     (when-let [why (p test)] [why])))]
        (when (seq gaps) (str/join "; " gaps))))))

(defn gate
  "A gate for need: an atom, nil until asked, then :open or the reason it is
  shut."
  [need]
  (atom {:need need, :state nil}))

(defn ask!
  "Asks the group, once, whether the gate opens. Returns nil if it does, or
  the reason it is shut."
  [g test]
  (locking g
    (when (nil? (:state @g))
      (let [why (missing test (:need @g))]
        (when why (warn "skipping the workload:" why))
        (swap! g assoc :state (or why :open))))
    (let [s (:state @g)]
      (when-not (= :open s) s))))

(defn shut
  "If the gate is shut, op completed unperformed, saying why, after a pause,
  so a skipped workload does not spin; else nil."
  [g op]
  (when-let [why (let [s (:state @g)] (when (and s (not= :open s)) s))]
    (Thread/sleep 1000)
    (assoc op :type :ok, :skipped why)))

(defn checker
  "c, unless the gate never opened: then valid, and :skipped with why."
  [g c]
  (reify checker/Checker
    (check [_ test history opts]
      (let [s (:state @g)]
        (if (and s (not= :open s))
          {:valid? true, :skipped s}
          (checker/check c test history opts))))))
