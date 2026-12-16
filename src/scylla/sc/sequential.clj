(ns scylla.sc.sequential
  "A sequential consistency test, after tidb.sequential and
  jepsen.cockroach.sequential.

  Verify that client order is consistent with DB order by performing queries
  (in four distinct transactions) like

  A: insert x
  A: insert y
  B: read y
  B: read x

  A's process order enforces that x must be visible before y; we should never
  observe y alone.

  Every subkey is its own partition, so the subkeys of one key are spread
  over tablets and Raft groups (with the keyspace's 32 initial tablets all
  five differ for about 7 keys in 10): the only SC workload whose ops span
  partitions. The donors spread subkeys over several tables for the same
  reason (CockroachDB 10, TiDB one per client); one table with tablets does
  that here."
  (:require [clojure.core.reducers :as r]
            [jepsen [checker :as checker]
                    [client  :as client]
                    [generator :as gen]]
            [knossos.op :as op]
            [scylla.sc [client :as c]
                       [db :as db]])
  (:import (clojure.lang PersistentQueue)))

(def table (str db/keyspace ".seq"))

(def key-count
  "Subkeys per key: :key-count 5 in the donors, not taken from the CLI's
  --key-count, which means something else to other workloads."
  5)

(defn subkeys
  "The subkeys used for a given key, in order."
  [key-count k]
  (mapv (partial str k "_") (range key-count)))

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
                          " (k text PRIMARY KEY)"))))))

  (invoke! [_ test op]
    (let [s    (:session conn)
          ks   (subkeys key-count (:value op))
          done (volatile! 0)]
      ; One with-errors around the whole op: the first error ends it, so a
      ; timed-out subkey makes the write :info and no later subkey is sent.
      (cond->
        (c/with-errors op
          (case (:f op)
            :write
            (do (doseq [k ks]
                  (c/execute s (str "INSERT INTO " table " (k) VALUES ('" k "')")
                             (c/write-opts test))
                  (vswap! done inc))
                (assoc op :type :ok))

            :read
            (->> ks
                 reverse
                 (mapv (fn [k]
                         (:k (first (c/execute s (str "SELECT k FROM " table
                                                      " WHERE k = '" k "'")
                                               (c/read-opts test))))))
                 (vector (:value op))
                 (assoc op :type :ok, :value))))
        ; A definite error after some subkeys went in: the write happened in
        ; part, so it is not :fail.
        (pos? @done) (update :type #(if (= :fail %) :info %)))))

  (close! [_ _]
    (c/close! conn))

  (teardown! [_ _])

  client/Reusable
  (reusable? [_ _] true))

(defn trailing-nil?
  "Does the given sequence contain a nil anywhere after a non-nil element?"
  [coll]
  (some nil? (drop-while nil? coll)))

(defn checker
  []
  (reify checker/Checker
    (check [this test history opts]
      (let [reads (->> history
                       (r/filter op/ok?)
                       (r/filter #(= :read (:f %)))
                       (r/map :value)
                       (into []))
            none (filter (comp (partial every? nil?) second) reads)
            some-nil (filter (comp (partial some nil?) second) reads)
            bad  (filter (comp trailing-nil? second) reads)
            all  (filter (fn [[k ks]]
                           (= (subkeys key-count k)
                              (reverse ks)))
                         reads)]
        {:valid?      (cond (seq bad)     false
                            ; No read succeeded: nothing was checked.
                            (empty? reads) :unknown
                            :else          true)
         :all-count   (count all)
         :some-count  (count some-nil)
         :none-count  (count none)
         :bad-count   (count bad)
         :bad         bad}))))

(defn gen
  "n writers emit sequential integer keys; the other threads read one of the
  last 2n keys whose write was invoked. The donors' Jepsen 0.1 generators,
  as 0.3 pure ones: a key enters the window when its write is dispatched,
  as in the donors, and not when the lazy seq of writes is realized, which
  is a key earlier. Starts with key 0, not nil, so reads never need
  filtering. No stagger of its own, unlike the donors: --rate sets the pace."
  [n]
  (let [last-written (atom (into PersistentQueue/EMPTY (repeat (* 2 n) 0)))]
    (gen/reserve n (gen/on-update
                     ; Only the writers' events come here.
                     (fn [this _ _ {:keys [type value]}]
                       (when (= :invoke type)
                         (swap! last-written #(-> % pop (conj value))))
                       this)
                     (map (fn [k] {:f :write, :value k}) (range)))
                 (fn [] {:f :read, :value (rand-nth @last-written)}))))

(defn workload
  [opts]
  ; One client would be a writer with no reader: nothing would be checked.
  (when (< (:concurrency opts 0) 2)
    (throw (IllegalArgumentException.
             "sc-sequential needs --concurrency 2 or more: a writer and a reader")))
  {:client    (->Client (atom false) nil)
   :generator (gen (max 1 (quot (:concurrency opts) 2)))
   :checker   (checker)})
