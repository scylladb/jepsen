(ns scylla.sc.long-fork-test
  (:require [clojure.test :refer [deftest is]]
            [jepsen.client :as client]
            [scylla.sc.client :as c]
            [scylla.sc.long-fork :as lf]))

(deftest txn-cql-test
  ; Group of key 7 with group size 3: keys 6-8, partition 2.
  (is (= "INSERT INTO jepsen_sc.long_fork (pk, ck, v) VALUES (2, 7, 1)"
         (lf/txn-cql [[:w 7 1]])))
  (is (= "SELECT ck, v FROM jepsen_sc.long_fork WHERE pk = 2 AND ck IN (8, 6, 7)"
         (lf/txn-cql [[:r 8 nil] [:r 6 nil] [:r 7 nil]]))))

(deftest read-test
  ; A key with no row reads nil, which long-fork takes as not yet written,
  ; and the values keep the order of the txn.
  (with-redefs [c/execute (fn [& _] [{:ck 7, :v 1}])]
    (is (= [[:r 8 nil] [:r 6 nil] [:r 7 1]]
           (:value (client/invoke! (lf/->Client (atom true) {:session :s})
                                   {} {:f :read, :value [[:r 8 nil] [:r 6 nil] [:r 7 nil]]}))))))
