(ns scylla.sc.long-fork
  "jepsen.tests.long-fork (as YugabyteDB, TiDB and Dgraph run it) on a
  Strong Consistency table: single-key inserts, and reads of a whole group
  of keys that must observe the inserts in one order. YugabyteDB's YCQL
  client gives every key its own partition and reads a group in one query
  through a secondary index; here a group is one partition (pk = k / n,
  ck = k), so a group read is one atomic SELECT ... ck IN (...)."
  (:require [clojure.string :as str]
            [jepsen.client :as client]
            [jepsen.tests.long-fork :as lf]
            [scylla.sc [client :as c]
                       [db :as db]]))

(def table (str db/keyspace ".long_fork"))

(def group-size
  "Keys per group, as jepsen.yugabyte.long-fork."
  3)

(defn txn-cql
  "The one CQL statement for a write of one key or a read of one group."
  [[[f k v] :as txn]]
  (let [pk (quot k group-size)]
    (case f
      :w (str "INSERT INTO " table " (pk, ck, v) VALUES (" pk ", " k ", " v ")")
      :r (str "SELECT ck, v FROM " table " WHERE pk = " pk " AND ck IN ("
              (str/join ", " (map second txn)) ")"))))

(defrecord Client [tbl-created? conn]
  client/Client
  (open! [this test node]
    (assoc this :conn (c/open test node)))

  (setup! [_ test]
    (locking tbl-created?
      (when (compare-and-set! tbl-created? false true)
        (c/retry-each
          (c/execute (:session conn)
                     (str "CREATE TABLE IF NOT EXISTS " table
                          " (pk int, ck int, v int, PRIMARY KEY (pk, ck))"))))))

  (invoke! [_ test op]
    (let [s   (:session conn)
          txn (:value op)]
      (c/with-errors op
        (case (:f op)
          :read (let [vs (into {} (map (juxt (comp long :ck) (comp long :v))
                                       (c/execute s (txn-cql txn) (c/read-opts test))))]
                  (assoc op :type :ok
                         :value (mapv (fn [[f k _]] [f k (get vs k)]) txn)))
          :write (do (c/execute s (txn-cql txn) (c/write-opts test))
                     (assoc op :type :ok))))))

  (close! [_ _]
    (c/close! conn))

  (teardown! [_ _])

  client/Reusable
  (reusable? [_ _] true))

(defn workload
  [opts]
  (assoc (lf/workload group-size)
         :client (->Client (atom false) nil)))
