(ns scylla.sc.independent-test
  (:require [clojure.test :refer [deftest is]]
            [jepsen [checker :as checker]
                    [generator :as gen]]
            [jepsen.generator.test :as gt]
            [scylla.sc.independent :as si]))

(def nodes ["n1" "n2" "n3"])

(defn rate
  "Invocations per second that generator g gives c clients under
  scylla.core's --rate stagger at hz, an op taking 1 ms, over 2 s."
  [c hz g]
  (->> (gt/simulate (gt/n+nemesis-context c)
                    (gen/clients (gen/time-limit 2 (gen/stagger (/ hz) g)))
                    (fn [_ op] (-> op (assoc :type :ok) (update :time + 1000000))))
       (filter (comp #{:invoke} :type))
       count
       (* 1/2)))

(defn ops-by-key
  "The invocations a client generator gives n clients, by independent key.
  An op takes 50 ms, so the clients of a key are busy together."
  [n gen]
  (->> (gt/simulate (gt/n+nemesis-context n)
                    (gen/clients gen)
                    (fn [_ op] (-> op (assoc :type :ok) (update :time + 50000000))))
       (filter (comp #{:invoke} :type))
       (group-by (comp first :value))))

(defn client-nodes
  "The nodes (process mod 3) whose clients invoked f among ops."
  [f ops]
  (->> ops (filter (comp #{f} :f)) (map #(mod (:process %) 3)) set))

(deftest final-reads-retry-test
  ; Right after the faults heal a client can be without its node: a key is
  ; read until a read is :ok. A key that cannot be read does not hold back
  ; the others, and the phase ends by itself.
  (let [tries (atom {})
        ops   (gt/simulate (gt/n+nemesis-context 12)
                           (gen/clients (si/final-reads (atom (sorted-set 0 1)) nil))
                           (fn [_ op]
                             (let [k (first (:value op))
                                   n (get (swap! tries update k (fnil inc 0)) k)]
                               ; Key 0 never reads; key 1 does at its third try.
                               (-> op
                                   (assoc :type (if (and (= 1 k) (< 2 n)) :ok :fail))
                                   (update :time + 1000000)))))
        types (fn [k] (->> ops
                           (remove (comp #{:invoke} :type))
                           (filter (comp #{k} first :value))
                           (map :type)))]
    (is (= [:fail :fail :ok] (types 1)))
    (is (< 10 (count (types 0))))
    (is (every? #{:fail} (types 0)))
    (is (< (:time (last ops)) 61e9))))

(defn stub [r]
  (reify checker/Checker (check [_ _ _ _] r)))

(deftest final-read-required-test
  (let [check (fn [r history]
                (:valid? (checker/check (si/final-read-required (stub r)) {} history {})))
        final {:type :ok, :f :read, :final? true}]
    (is (true? (check {:valid? true} [final])))
    ; Neither a failed final read nor a read of the main phase counts.
    (is (= :unknown (check {:valid? true} [(assoc final :type :fail)])))
    (is (= :unknown (check {:valid? true} [{:type :ok, :f :read}])))
    ; A failed key stays failed.
    (is (false? (check {:valid? false} [])))))
