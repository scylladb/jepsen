(ns scylla.sc.multi-key-acid
  "jepsen.yugabyte.multi-key-acid on a Strong Consistency table: reads and
  batches of writes over 3 registers, checked for linearizability by
  Knossos. YCQL keyed the table (id, ik) and wrote with BEGIN TRANSACTION;
  here the independent key ik is the partition and id the clustering key,
  so a write is one single-partition BATCH and a read one SELECT ... id IN.
  A missing row reads -1, not nil: the donor's model takes a nil read as
  always legal, which would hide a lost write."
  (:require [clojure.string :as str]
            [jepsen [checker     :as checker]
                    [client      :as client]
                    [generator   :as gen]
                    [independent :as independent]
                    [util        :as util]]
            [jepsen.checker.timeline :as timeline]
            [knossos.model :as model]
            [scylla.sc [client      :as c]
                       [db          :as db]
                       [independent :refer [final-read-required final-reads
                                            reserve-half]]])
  (:import (knossos.model Model)))

(def table (str db/keyspace ".multi_key_acid"))

(defrecord MultiRegister []
  Model
  (step [this op]
    (reduce (fn [state [f k v]]
              ; Apply this particular op
              (case f
                :r (if (or (nil? v)
                           (= v (get state k)))
                     state
                     (reduced
                       (model/inconsistent
                         (str (pr-str (get state k)) "≠" (pr-str v)))))
                :w (assoc state k v)))
            this
            (:value op))))

(defn multi-register
  "The donor's model: registers identified by keys, from a map of initial
  keys to values. An op's value is a transaction, a sequence of [f k v]
  tuples: f is :r or :w, k a key, v a value. The op's own :f is not looked
  at. Nil reads are always legal, which is why the client reads a missing
  row as -1."
  [values]
  (map->MultiRegister values))

; Three keys, five possible values per key.
(def key-range (vec (range 3)))
(defn rand-val [] (rand-int 5))

(defn r
  "Read a random subset of keys."
  [_ _]
  (->> (util/random-nonempty-subset key-range)
       (mapv (fn [k] [:r k nil]))
       (array-map :type :invoke, :f :read, :value)))

(defn w
  "Write a random subset of keys."
  [_ _]
  (->> (util/random-nonempty-subset key-range)
       (mapv (fn [k] [:w k (rand-val)]))
       (array-map :type :invoke, :f :write, :value)))

(defn txn-cql
  "The one CQL statement for a read-only or write-only txn in partition ik."
  [ik [[f] :as txn]]
  (if (= :r f)
    (str "SELECT id, val FROM " table " WHERE ik = " ik " AND id IN ("
         (str/join ", " (map second txn)) ")")
    (str "BEGIN BATCH "
         (str/join (map (fn [[_ k v]]
                          (str "INSERT INTO " table " (ik, id, val) VALUES ("
                               ik ", " k ", " v "); "))
                        txn))
         "APPLY BATCH")))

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
                          " (ik int, id int, val int, PRIMARY KEY (ik, id))"))))))

  (invoke! [_ test op]
    (let [s        (:session conn)
          [ik txn] (:value op)]
      (c/with-errors op
        (case (:f op)
          :read
          (let [vs (into {} (map (juxt (comp long :id) (comp long :val))
                                 (c/execute s (txn-cql ik txn) (c/read-opts test))))]
            (assoc op :type :ok
                   :value (independent/tuple
                            ik (mapv (fn [[f k _]] [f k (get vs k -1)]) txn))))

          :write
          (do (c/execute s (txn-cql ik txn) (c/write-opts test))
              (assoc op :type :ok))))))

  (close! [_ _]
    (c/close! conn))

  (teardown! [_ _])

  client/Reusable
  (reusable? [_ _] true))

(defn workload
  "jepsen.yugabyte.multi-key-acid/workload without its :concurrency and
  :rate: 2 clients per node share a key, half reading, half writing, so
  --concurrency must be a multiple of 2n. The final read of every key goes
  through scylla.sc.independent/final-reads (no gen/track in Jepsen 0.3.10)."
  [opts]
  (let [n    (count (:nodes opts))
        ks   (atom (sorted-set))]
    {:client    (->Client (atom false) nil)
     :generator (independent/concurrent-generator
                  (* 2 n)
                  (range)
                  (fn [k]
                    (swap! ks conj k)
                    (->> (reserve-half (* 2 n) r w)
                         ; Twice the key's clients; the donor has as many,
                         ; which ends a key at its first :info: a client goes
                         ; on as a new process after an :info.
                         (gen/process-limit (* 4 n))
                         (gen/limit 4096))))
     :final-generator (final-reads ks (constantly (mapv (fn [k] [:r k nil]) key-range)))
     :checker   (independent/checker
                  (final-read-required
                    (checker/compose
                      {:timeline (timeline/html)
                       :linear   (checker/linearizable
                                   {:model (multi-register
                                             (zipmap key-range (repeat -1)))})})))}))
