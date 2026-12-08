(ns scylla.sc.list-append-test
  (:require [clojure.test :refer [deftest is]]
            [jepsen [checker :as checker]
                    [independent :as independent]]
            [scylla.sc.independent-test :refer [check final-ops]]
            [scylla.sc.list-append :as la]))

(deftest txn-cql-test
  (is (= "SELECT ck, v FROM jepsen_sc.lists WHERE pk = 9 AND ck IN (3, 7)"
         (la/txn-cql 9 [[:r 3 nil] [:r 7 nil]])))
  (is (= (str "BEGIN BATCH "
              "UPDATE jepsen_sc.lists SET v = v + [1] WHERE pk = 0 AND ck = 3; "
              "UPDATE jepsen_sc.lists SET v = v + [4] WHERE pk = 0 AND ck = 7; "
              "APPLY BATCH")
         (la/txn-cql 0 [[:append 3 1] [:append 7 4]]))))

(deftest final-reads-test
  ; Every partition is read once more after the faults heal: one read of
  ; every key its txns named.
  (let [[main final] (final-ops (la/workload {:key-count 3, :max-txn-length 3,
                                              :max-writes-per-key 4})
                                300)]
    (is (< 1 (count main)))
    (doseq [[pk ops] main]
      (let [reads (filter #(= pk (first (:value %))) final)
            txn   (second (:value (first reads)))]
        (is (= 1 (count reads)) (str "partition " pk))
        (is (:final? (first reads)))
        (is (every? #(= :r (first %)) txn))
        (is (every? (set (map second txn))
                    (mapcat #(map second (second (:value %))) ops))
            (str "partition " pk))))))

(deftest final-read-required-test
  (let [append [{:type :invoke, :process 0, :f :txn, :value (independent/tuple 5 [[:append 0 1]])}
                {:type :ok,     :process 0, :f :txn, :value (independent/tuple 5 [[:append 0 1]])}]
        read   (fn [v final?]
                 [{:type :invoke, :process 1, :f :txn, :value (independent/tuple 5 [[:r 0 nil]]), :final? final?}
                  {:type :ok,     :process 1, :f :txn, :value (independent/tuple 5 [[:r 0 v]]), :final? final?}])
        check  #(check (:checker (la/workload {})) %)]
    (is (true? (check (concat append (read [1] true)))))
    ; An acknowledged append that no read saw, missing after the faults
    ; healed: Elle needs no other read to call it lost. The final read relies
    ; on that.
    (is (false? (check (concat append (read nil true)))))
    (is (= :unknown (check (concat append (read [1] false)))))))

(deftest final-reads-fail-test
  ; scylla.core composes checker/stats, which fails an :f with no :ok op:
  ; final reads that all failed must leave the run :unknown, not false.
  (let [w      (la/workload {:key-count 3, :max-txn-length 3, :max-writes-per-key 4})
        fr     (first (second (final-ops w 300)))
        append {:process 0, :f :txn, :value (independent/tuple (first (:value fr)) [[:append 0 1]])}]
    (is (= :unknown
           (check (checker/compose {:stats (checker/stats), :workload (:checker w)})
                  [(assoc append :type :invoke) (assoc append :type :ok)
                   (assoc fr :process 1) (assoc fr :process 1, :type :fail)])))))
