(ns scylla.sc.set-test
  (:require [clojure.test :refer [deftest is]]
            [jepsen [checker :as checker]
                    [generator :as gen]
                    [history :as h]]
            [scylla.sc.independent-test :refer [client-nodes nodes ops-by-key stub]]
            [scylla.sc.set :as set]))

(deftest every-key-adds-and-reads-test
  ; 12 clients are two key groups. Jepsen 0.3.10's gen/reserve counts threads
  ; from 0, so the second group read a key nobody added to.
  (let [by-key (ops-by-key 12 (gen/limit 600 (:generator (set/workload {:nodes nodes}))))]
    (is (= [0 1] (sort (keys by-key))))
    (doseq [[k ops] by-key, f [:add :read]]
      ; One client per node adds, one reads.
      (is (= #{0 1 2} (client-nodes f ops)) (str "key " k " " f))
      (is (= 3 (count (distinct (map :process (filter (comp #{f} :f) ops)))))
          (str "key " k " " f)))))

(deftest vacuous-ok-test
  ; set-full on a key with no add attempts.
  (is (true? (:valid? (checker/check
                        (set/vacuous-ok (stub {:valid? :unknown :attempt-count 0}))
                        {} [] {}))))
  ; Adds that were never read stay :unknown.
  (is (= :unknown (:valid? (checker/check
                             (set/vacuous-ok (stub {:valid? :unknown :attempt-count 3}))
                             {} [] {}))))
  (is (false? (:valid? (checker/check
                         (set/vacuous-ok (stub {:valid? false :attempt-count 3}))
                         {} [] {})))))

(deftest checker-test
  (let [check (fn [ops]
                (->> ops
                     (map-indexed (fn [i op] (assoc op :index i, :time (* i 10000000))))
                     h/history
                     (#(checker/check (set/checker) {} % {}))
                     :valid?))
        add   [{:type :invoke, :f :add, :value 0, :process 0}
               {:type :ok,     :f :add, :value 0, :process 0}]
        stale [{:type :invoke, :f :read, :process 1}
               {:type :ok,     :f :read, :process 1, :value #{}}]
        final [{:type :invoke, :f :read, :process 1, :final? true}
               {:type :ok,     :f :read, :process 1, :value #{0}, :final? true}]]
    (is (true? (check (concat add final))))
    ; A read that began after an add was acknowledged and does not hold the
    ; element fails the set, though a later read finds it.
    (is (false? (check (concat add stale final))))
    ; Read, but not after the faults healed.
    (is (= :unknown (check (concat add (map #(dissoc % :final?) final)))))
    ; No add to judge.
    (is (true? (check final)))))
