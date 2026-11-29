(ns jepsen.turborel.verdict
  "A test's verdict as a small JSON file, verdict.json in its store, which the
  workflow reads to tabulate runs: whether the history is valid, and which
  checks failed, broke as their isolation level allows, or could not tell,
  with the anomalies each found."
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [jepsen [checker :as checker]
                    [store :as store]]))

(defn- check?
  "Is x a check's result: a map with :valid?, and not a sorted map of
  values, whose comparator a keyword cannot be looked up by?"
  [x]
  (and (map? x) (not (sorted? x)) (contains? x :valid?)))

(defn- leaves
  "[path result] of every check in results whose :valid? is v and none of
  whose own checks is."
  [results v]
  (letfn [(walk [path m]
            (let [kids (filter (fn [[_ x]] (check? x)) m)
                  hits (mapcat (fn [[k x]] (walk (conj path k) x)) kids)]
              (cond (seq hits)                         hits
                    (= v (:valid? m))                  [[path m]]
                    :else                              [])))]
    (walk [] results)))

(defn- found?
  "Does x hold something found: a non-empty collection, or a map of them,
  not a map of counts that are all zero or of empty collections?"
  [x]
  (cond (map? x)  (and (not (check? x)) (some found? (vals x)))
        (coll? x) (boolean (seq x))
        (number? x) (not (zero? x))
        :else     false))

(defn- findings
  "What a failed check found: Elle's anomaly types, or the names of its
  non-empty findings."
  [m]
  (or (some->> (:anomaly-types m) (map name) seq vec)
      (->> m
           (keep (fn [[k x]]
                   (when (and (not (#{:valid? :would-be-valid? :expected} k))
                              (coll? x)
                              (found? x))
                     (name k))))
           (remove #{"ok-count" "acknowledged" "cases-made" "blocked-states"
                     "login-refusals-during-run" "forgotten" "forgotten-count"
                     "final-types" "reads" "by-f" "read-after-on" "catch-up-ms"})
           vec)))

(defn- json
  [x]
  (cond (map? x)     (str "{" (str/join "," (map (fn [[k v]] (str (json (name k)) ":" (json v))) x)) "}")
        (coll? x)    (str "[" (str/join "," (map json x)) "]")
        (string? x)  (str "\"" (-> x (str/replace "\\" "\\\\") (str/replace "\"" "\\\"")
                                   (str/replace "\n" "\\n")) "\"")
        (keyword? x) (json (name x))
        (nil? x)     "null"
        :else        (str x)))

(defn summary
  [results]
  {:valid      (:valid? results)
   :failed     (mapv (fn [[p m]] {:check (str/join "/" (map name p)), :found (findings m)})
                     (leaves results false))
   :unknown    (mapv (fn [[p m]] {:check (str/join "/" (map name p))
                                  :why   (str (or (:error m) (:cause m) ""))})
                     (leaves results :unknown))
   :expected   (->> (tree-seq coll? seq results)
                    (filter #(and (check? %) (:expected %) (false? (:would-be-valid? %))))
                    (mapv (fn [m] {:found (findings m), :why (:expected m)})))})

(defn checker
  "Wraps a test's checker, writing verdict.json as the results are known."
  [c]
  (reify checker/Checker
    (check [_ test history opts]
      (let [r (checker/check c test history opts)]
        (spit (store/path! test "verdict.json") (json (summary r)))
        r))))
