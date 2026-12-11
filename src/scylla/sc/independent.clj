(ns scylla.sc.independent
  "Helpers for the workloads over jepsen.independent keys: the clients of a
  key split in two halves, a final read of every key, and the checker that
  requires it."
  (:require [jepsen [checker     :as checker]
                    [generator   :as gen]
                    [independent :as independent]])
  (:import (clojure.lang PersistentQueue)))

;; jepsen.yugabyte.set reads every key at the end through
;; jepsen.independent/track-keys and final-generator, which need gen/track:
;; not in Jepsen 0.3.10. The keys each workload's generator records do the same.

(defrecord FinalReads [value todo pending]
  ; todo: a queue of [key, time it may be read again], in time order.
  ; pending: process -> the key it reads.
  gen/Generator
  (op [this test ctx]
    (if-let [[k t] (peek todo)]
      (let [op (gen/fill-in-op {:f      :read
                                :value  (independent/tuple k (value k))
                                :final? true}
                               ctx)]
        (if (= :pending op)
          [:pending this]
          [(update op :time max t)
           (FinalReads. value (pop todo) (assoc pending (:process op) k))]))
      (when (seq pending)
        [:pending this])))

  (update [this test ctx {:keys [type process time]}]
    (let [k (get pending process)]
      (if (or (nil? k) (= :invoke type))
        this
        (FinalReads. value
                     (cond-> todo
                       (not= :ok type) (conj [k (+ time 1000000000)]))
                     (dissoc pending process))))))

(defn final-reads
  "Reads of every key in @ks, marked :final?; (value k) is the
  value of key k's read. Each key is read until a read is :ok, a second
  after each failed one, the keys side by side, for a minute at most: right
  after the faults heal a client can still be without its node, and a key
  with no read then would keep its last writes unchecked. Not gen/any of a
  generator per key, which costs O(keys) per operation: 22 s of the minute
  for 5000 keys."
  [ks value]
  (gen/time-limit
    60
    ; A delay, as the keys are known only when the phase begins.
    (delay (FinalReads. value
                        (into PersistentQueue/EMPTY (map (fn [k] [k 0]) @ks))
                        {}))))

(defn final-read-required
  "A key with no :ok final read was not read after the faults healed: what
  was acknowledged since its last read was never looked for. Its verdict,
  unless it already failed, is :unknown."
  [chk]
  (reify checker/Checker
    (check [_ test history opts]
      (let [r (checker/check chk test history opts)]
        (if (or (false? (:valid? r))
                (some #(and (:final? %) (= :ok (:type %))) history))
          r
          (assoc r :valid? :unknown, :final-read? false))))))

(defn reserve-half
  "gen/reserve for the generator of one key: of the c clients that
  independent/concurrent-generator gives a key, the first half run a and the
  rest b, one client per node each. Jepsen 0.3.10's gen/reserve counts
  threads from 0, so in every key group but the first nothing would run a."
  [c a b]
  (let [a? #(and (integer? %) (< (mod % c) (/ c 2)))]
    (gen/any (gen/on-threads a? a)
             (gen/on-threads (complement a?) b))))
