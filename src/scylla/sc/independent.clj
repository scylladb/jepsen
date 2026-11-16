(ns scylla.sc.independent
  "Helpers for the workloads over jepsen.independent keys: the clients of a
  key split in two halves, a final read of every key, and the checker that
  requires it."
  (:require [jepsen [checker     :as checker]
                    [generator   :as gen]
                    [independent :as independent]]))

;; jepsen.yugabyte.set reads every key at the end through
;; jepsen.independent/track-keys and final-generator, which need gen/track:
;; not in Jepsen 0.3.10. The keys the per-key fn was called with do the same.

(defn final-reads
  "Reads of every key in the atom keys, marked :final?. A key is read about
  once a second until a read is :ok, the keys side by side, for a minute at
  most: right after the faults heal a client can still be without its node,
  and a key with no read then would keep its last writes unchecked."
  [keys value]
  (gen/time-limit
    60
    ; A delay, as the keys are known only when the phase begins.
    (delay (apply gen/any
                  (map (fn [k]
                         (->> {:f :read, :value (independent/tuple k value), :final? true}
                              gen/repeat
                              (gen/stagger 1)
                              gen/until-ok))
                       @keys)))))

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
