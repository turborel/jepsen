(ns jepsen.turborel.workload.monotonic
  "Counters that only go up, one row of MONOTONIC per key. An :inc reads a
  key and writes it one more, in one transaction, returning the value it
  wrote; a :read reads every key.

  Checked:
  - no two acknowledged increments of a key wrote the same value: a lost
    update otherwise, which READ COMMITTED allows (the check is kept there,
    but expected to break);
  - each process sees every key's value never go down (monotonic reads, and
    reads of its own writes, within a session); kept at READ COMMITTED but
    expected to break, as a lost update writes a key back under a value
    already seen;
  - across processes, an operation that begins after another completed sees
    every key at least as high as that one did (real-time order, which a
    strict serializable database gives and a sequentially consistent one
    need not)."
  (:require [jepsen [checker :as checker]
                    [client :as client]
                    [generator :as gen]
                    [history :as h]
                    [random :as rand]]
            [jepsen.turborel [isolation :as isolation]
                             [client :as tc]]))

(def table "MONOTONIC")

(def key-count 4)

(defrecord Client [conn]
  client/Client
  (open! [this test node] (assoc this :conn (tc/conn-state node)))

  (setup! [this test]
    (tc/create-tables!
      test [[table (str "CREATE TABLE " table " (K INTEGER PRIMARY KEY, V BIGINT NOT NULL)")]]))

  (invoke! [this test op]
    (case (:f op)
      :inc  (let [k (int (:value op))]
              (tc/with-txn [c conn test op true]
                (let [v  (tc/->long (ffirst (tc/query c (str "SELECT V FROM " table
                                                               " WHERE K = ?") k)))
                      v' (inc (or v 0))]
                  (if v
                    (tc/execute! c (str "UPDATE " table " SET V = ? WHERE K = ?") v' k)
                    (tc/execute! c (str "INSERT INTO " table " (K, V) VALUES (?, ?)") k v'))
                  (tc/result {k v'} {:key k}))))
      :read (tc/with-txn [c conn test op false]
              (into (sorted-map)
                    (map (fn [[k v]] [(long k) (long v)]))
                    (tc/query c (str "SELECT K, V FROM " table))))))

  (teardown! [this test])
  (close! [this test] (tc/drop-conn! conn)))

(defn completed-ops
  "Each ok client op, as {:process, :f, :invoke, :complete, :value {k v}},
  :invoke and :complete the indices of its invocation and completion."
  [history]
  (loop [ops     (seq (h/client-ops history))
         pending {}
         out     (transient [])]
    (if-not ops
      (persistent! out)
      (let [op (first ops)
            p  (:process op)]
        (if (= :invoke (:type op))
          (recur (next ops) (assoc pending p op) out)
          (let [inv (get pending p)]
            (recur (next ops)
                   (dissoc pending p)
                   (if (and inv (= :ok (:type op)) (map? (:value op)))
                     (conj! out {:process  p
                                 :f        (:f op)
                                 :invoke   (:index inv)
                                 :complete (:index op)
                                 :value    (:value op)})
                     out))))))))

(defn lost-updates
  [ops]
  (->> ops
       (filter (comp #{:inc} :f))
       (mapcat (comp seq :value))
       (group-by identity)
       (keep (fn [[kv xs]] (when (< 1 (count xs)) {:key-value kv, :count (count xs)})))
       (take 16)
       vec))

(defn non-monotonic
  "Ops of a process seeing a key lower than it saw before."
  [ops]
  (->> ops
       (group-by :process)
       (mapcat (fn [[p ops]]
                 (loop [ops  (sort-by :complete ops)
                        seen {}
                        errs []]
                   (if-let [op (first ops)]
                     (let [bad (keep (fn [[k v]]
                                       (when (< v (get seen k Long/MIN_VALUE))
                                         {:process p, :key k, :saw v
                                          :before (get seen k), :op op}))
                                     (:value op))]
                       (recur (next ops)
                              (merge-with max seen (:value op))
                              (into errs bad)))
                     errs))))
       (take 16)
       vec))

(defn real-time-violations
  "Ops that saw a key lower than an op which completed before they began."
  [ops]
  (let [by-complete (vec (sort-by :complete ops))
        n           (count by-complete)]
    (loop [ops  (sort-by :invoke ops)
           i    0
           seen {}
           errs (transient [])]
      (if-let [op (first ops)]
        (let [[i seen] (loop [i i, seen seen]
                         (if (and (< i n) (< (:complete (nth by-complete i)) (:invoke op)))
                           (recur (inc i) (merge-with max seen (:value (nth by-complete i))))
                           [i seen]))
              bad (keep (fn [[k v]]
                          (when (< v (get seen k Long/MIN_VALUE))
                            {:key k, :saw v, :already-seen (get seen k), :op op}))
                        (:value op))]
          (recur (next ops) i seen (reduce conj! errs bad)))
        (vec (take 16 (persistent! errs)))))))

(defn part-checker
  "A checker of one property, (f ops), which holds if it finds nothing."
  [f]
  (reify checker/Checker
    (check [_ test history _]
      (let [ops (completed-ops history)
            bad (f ops)]
        {:valid?   (empty? bad)
         :ok-count (count ops)
         :errors   bad}))))

(defn checker
  [opts]
  (checker/compose
    {:lost-update   (isolation/at-least
                      (:isolation opts) [:repeatable-read :serializable]
                      (part-checker lost-updates)
                      "READ COMMITTED lets a transaction write back a value it read, over a commit made since its statement's snapshot")
     ; A lost update writes back a value under one already seen, so where
     ; lost updates are allowed, reads that go back are too.
     :monotonic     (isolation/at-least
                      (:isolation opts) [:repeatable-read :serializable]
                      (part-checker non-monotonic)
                      "READ COMMITTED's lost updates write a key back under a value already seen")
     :real-time     (isolation/at-least
                      (:isolation opts) [:repeatable-read :serializable]
                      (part-checker real-time-violations)
                      "READ COMMITTED's lost updates write a key back under a value already seen")}))

(defn workload
  [opts]
  {:client          (Client. nil)
   :generator       (gen/mix [(fn [_ _] {:f :inc, :value (rand/long key-count)})
                              (gen/repeat {:f :read})])
   :final-generator (gen/until-ok (gen/repeat {:f :read}))
   :checker         (checker opts)})
