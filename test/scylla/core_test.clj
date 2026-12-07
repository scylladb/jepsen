(ns scylla.core-test
  (:require [clojure.test :refer [deftest is]]
            [jepsen.generator.test :as gt]
            [scylla.core :as core]))

(def opts
  {:workload :batch-set, :nemesis [], :time-limit 1, :rate 10, :nemesis-interval 10,
   :partition-targets [:majority], :nodes ["n1" "n2" "n3"], :install-scylla false})

(deftest final-reads-wait-test
  ; The wait and the final reads were one phase: the sleep held one thread and
  ; the reads began at once, on a cluster that had just been healed.
  (let [ops   (gt/simulate (gt/n+nemesis-context 6)
                           (:generator (core/scylla-test opts))
                           (fn [_ op]
                             (case (:type op)
                               :sleep (update op :time + (long (* 1e9 (:value op))))
                               :log   op
                               (-> op (assoc :type :ok) (update :time + 1000000)))))
        final (drop-while (comp not #{:log} :type) ops)]
    (is (<= (+ (:time (first final)) 10e9)
            (:time (first (filter (comp #{:invoke} :type) final)))))))
