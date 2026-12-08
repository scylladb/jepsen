(ns scylla.sc.register-test
  (:require [clojure.test :refer [deftest is]]
            [jepsen.independent :as independent]
            [scylla.sc.independent-test :refer [check final-ops]]
            [scylla.sc.register :as reg]))

(deftest final-reads-test
  ; Every key is read once more after the faults heal.
  (let [[main final] (final-ops (reg/workload {}) 300)]
    (is (< 1 (count main)))
    (is (every? (set (map (comp first :value) final)) (keys main)))
    (is (every? #(and (:final? %) (= :read (:f %)) (nil? (second (:value %)))) final))))

(deftest final-read-required-test
  (let [w     [{:type :invoke, :process 0, :f :write, :value (independent/tuple 0 3)}
               {:type :ok,     :process 0, :f :write, :value (independent/tuple 0 3)}]
        read  (fn [v final?]
                [{:type :invoke, :process 1, :f :read, :value (independent/tuple 0 nil), :final? final?}
                 {:type :ok,     :process 1, :f :read, :value (independent/tuple 0 v), :final? final?}])
        check #(check (:checker (reg/workload {})) %)]
    (is (true? (check (concat w (read 3 true)))))
    ; Read, but not after the faults healed: its writes since were not looked for.
    (is (= :unknown (check (concat w (read 3 false)))))))
