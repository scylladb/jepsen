(ns scylla.sc.set
  "Adds elements to sets and reads them back, after jepsen.yugabyte.set: a
  set is a partition, an element a clustering row added by a plain INSERT
  (the YCQL client used a counter or a secondary index, which SC rejects),
  a read is one SELECT of the partition. Scylla does not page a read of an
  SC table, so a read is atomic. Checked by set-full with :linearizable?
  true: an add acknowledged before a read began must be in that read. After
  the nemesis heals, every set is read once more, so an acknowledged add
  lost by a crash fails the run. The client also serves
  scylla.sc.causal-reverse."
  (:require [jepsen [checker     :as checker]
                    [client      :as client]
                    [generator   :as gen]
                    [independent :as independent]]
            [scylla.sc [client      :as c]
                       [db          :as db]
                       [independent :refer [final-read-required final-reads
                                            reserve-half]]]))

(def table (str db/keyspace ".sets"))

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
                          " (pk int, element int, PRIMARY KEY (pk, element))"))))))

  (invoke! [_ test op]
    (let [s     (:session conn)
          [k v] (:value op)]
      (c/with-errors op
        (case (:f op)
          ; :write is causal-reverse's name for an add.
          (:add :write)
          (do (c/execute s (str "INSERT INTO " table " (pk, element) VALUES ("
                                k ", " v ")")
                         (c/write-opts test))
              (assoc op :type :ok))

          ; A set, not a seq: causal-reverse diffs it with clojure.set.
          :read (->> (c/execute s (str "SELECT element FROM " table
                                       " WHERE pk = " k)
                                (c/read-opts test))
                     (map (comp long :element))
                     (into (sorted-set))
                     (independent/tuple k)
                     (assoc op :type :ok :value))))))

  (close! [_ _]
    (c/close! conn))

  (teardown! [_ _])

  client/Reusable
  (reusable? [_ _] true))

(defn vacuous-ok
  "A key with no add invoked (one started just before the time limit) has no
  element to judge; set-full calls it :unknown, which would hide every other
  key's verdict. It is valid, marked :vacuous?. A key whose adds were all
  invoked but none read stays :unknown."
  [chk]
  (reify checker/Checker
    (check [_ test history opts]
      (let [r (checker/check chk test history opts)]
        (cond-> r
          (and (= :unknown (:valid? r)) (zero? (:attempt-count r)))
          (assoc :valid? true :vacuous? true))))))

(defn checker
  "The checker of one set."
  []
  (vacuous-ok
    (final-read-required
      (checker/set-full {:linearizable? true}))))

(defn adds
  []
  (->> (range)
       (map (fn [x] {:f :add, :value x}))))

(defn reads
  []
  (gen/repeat {:f :read}))

(defn workload
  "jepsen.yugabyte.set/workload without its :concurrency: 2 clients per node
  share a key, half adding, half reading, so --concurrency must be a
  multiple of 2n."
  [opts]
  (let [c    (* 2 (count (:nodes opts)))
        ks   (atom (sorted-set))]
    {:client         (->Client (atom false) nil)

     :generator
     (independent/concurrent-generator
       c
       (range)
       (fn [k]
         (swap! ks conj k)
         (->> (reserve-half c (adds) (reads))
              ; This test is quadratic, so don't go *too* large.
              ; Also bounds the unpaged SC read: ~8k rows.
              (gen/limit 16384)
              ; We want to measure this over a variety of timescales:
              ; 100 us, 1 ms, 10 ms, 100 ms.
              (gen/stagger (/ (Math/pow 10 (mod k 4))
                              10000)))))

     ; A final read of every key at the end
     :final-generator (final-reads ks (constantly nil))

     :checker (independent/checker (checker))}))
