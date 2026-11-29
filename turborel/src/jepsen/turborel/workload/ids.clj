(ns jepsen.turborel.workload.ids
  "Generated keys, which must never repeat, whatever the faults: values of
  the sequence generator IDS_SEQ (NEXT VALUE FOR, in a transaction that also
  records the value in IDS_SEQ_USED), and identity values of IDS_IDENTITY
  (GENERATED ALWAYS AS IDENTITY, read back through FINAL TABLE of the
  INSERT). Gaps are allowed; a value acknowledged twice is not, nor two rows
  of IDS_IDENTITY of one ID in the final read."
  (:require [jepsen [checker :as checker]
                    [client :as client]
                    [generator :as gen]
                    [history :as h]]
            [jepsen.turborel.sql :as sql]))

(defn tables
  []
  [["IDS_ONE"      "CREATE TABLE IDS_ONE (X INTEGER PRIMARY KEY)"]
   ["IDS_SEQ_USED" "CREATE TABLE IDS_SEQ_USED (ID BIGINT PRIMARY KEY)"]
   ["IDS_IDENTITY" (str "CREATE TABLE IDS_IDENTITY (ID BIGINT GENERATED ALWAYS AS IDENTITY, "
                        "TAG INTEGER NOT NULL)")]])

(defrecord Client [conn]
  client/Client
  (open! [this test node] (assoc this :conn (sql/conn-state node)))

  (setup! [this test]
    (sql/create-tables! test (tables))
    (sql/with-admin-conn
      test 180000
      (fn [c]
        (locking tables
          (when (empty? (sql/query c "SELECT X FROM IDS_ONE"))
            (sql/ddl! c "CREATE SEQUENCE IDS_SEQ AS BIGINT START WITH 1")
            (sql/execute! c "INSERT INTO IDS_ONE (X) VALUES (1)"))))))

  (invoke! [this test op]
    (case (:f op)
      :sequence (sql/with-txn [c conn test op true]
                  (let [v (sql/->long (ffirst (sql/query c "SELECT NEXT VALUE FOR IDS_SEQ FROM IDS_ONE")))]
                    (sql/execute! c "INSERT INTO IDS_SEQ_USED (ID) VALUES (?)" v)
                    v))
      :identity (sql/with-txn [c conn test op true]
                  (sql/->long (ffirst (sql/query c (str "SELECT ID FROM FINAL TABLE "
                                                        "(INSERT INTO IDS_IDENTITY (TAG) VALUES (1))")))))
      :read     (sql/with-txn [c conn test op false]
                  {:sequence (mapv (comp long first) (sql/query c "SELECT ID FROM IDS_SEQ_USED"))
                   :identity (mapv (comp long first) (sql/query c "SELECT ID FROM IDS_IDENTITY"))})))

  (teardown! [this test])
  (close! [this test] (sql/drop-conn! conn)))

(defn duplicates
  [xs]
  (->> (frequencies xs)
       (keep (fn [[x n]] (when (< 1 n) [x n])))
       (take 32)
       (into (sorted-map))))

(defn checker
  []
  (reify checker/Checker
    (check [_ test history _]
      (let [oks    (filter #(= :ok (:type %)) (h/client-ops history))
            by-f   (fn [f] (keep #(when (= f (:f %)) (:value %)) oks))
            final  (last (by-f :read))
            dups   {:sequence       (duplicates (by-f :sequence))
                    :identity       (duplicates (by-f :identity))
                    :sequence-rows  (duplicates (:sequence final))
                    :identity-rows  (duplicates (:identity final))}
            lost   (when final
                     {:sequence (count (remove (set (:sequence final)) (by-f :sequence)))
                      :identity (count (remove (set (:identity final)) (by-f :identity)))})]
        {:valid?         (and (every? empty? (vals dups))
                              (some? final)
                              (every? zero? (vals lost)))
         :acknowledged   {:sequence (count (by-f :sequence))
                          :identity (count (by-f :identity))}
         :final-read?    (some? final)
         :duplicated     dups
         :lost           lost}))))

(defn workload
  [opts]
  {:client          (Client. nil)
   :generator       (gen/mix [(gen/repeat {:f :sequence})
                              (gen/repeat {:f :identity})])
   :final-generator (gen/until-ok (gen/repeat {:f :read}))
   :checker         (checker)})
