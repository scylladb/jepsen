(ns scylla.sc.sequential-test
  (:require [clojure.test :refer [deftest is]]
            [jepsen [checker :as checker]
                    [client :as client]
                    [generator :as gen]]
            [jepsen.generator.test :as gt]
            [scylla.sc.client :as c]
            [scylla.sc.independent-test :refer [rate]]
            [scylla.sc.sequential :as sq])
  (:import (com.datastax.driver.core.exceptions NoHostAvailableException)))

(deftest subkeys-test
  (is (= ["7_0" "7_1" "7_2"] (sq/subkeys 3 7))))

(defn read-op
  "An ok read of key k; vs are the subkeys' values in read (reverse) order."
  [k vs]
  {:type :ok, :f :read, :value [k vs]})

(deftest checker-test
  (let [check (fn [h] (checker/check (sq/checker) {} h {}))]
    (is (true? (:valid? (check [(read-op 1 ["1_4" "1_3" "1_2" "1_1" "1_0"])
                                (read-op 2 [nil nil "2_2" "2_1" "2_0"])
                                (read-op 3 [nil nil nil nil nil])]))))
    ; 3_4 visible, 3_0 written before it is not.
    (let [r (check [(read-op 3 ["3_4" "3_3" "3_2" "3_1" nil])])]
      (is (false? (:valid? r)))
      (is (= 1 (:bad-count r))))
    ; No read succeeded: nothing was checked.
    (is (= :unknown (:valid? (check []))))
    (is (= :unknown (:valid? (check [(assoc (read-op 1 ["1_4" nil nil nil nil]) :type :fail)]))))))

(deftest partial-write-test
  ; A write refused after some subkeys went in happened in part: :info.
  ; Refused at the first subkey, it did not happen: :fail.
  (let [calls (atom 0)
        write #(do (reset! calls %)
                   (:type (client/invoke! (sq/->Client (atom true) {:session :s})
                                          {} {:f :write, :value 1})))]
    (with-redefs [c/execute (fn [& _]
                              (when (< 2 (swap! calls inc))
                                (throw (NoHostAvailableException. (java.util.HashMap.)))))]
      (is (= :info (write 0)))
      (is (= :fail (write 2))))))

(deftest read-order-test
  ; From the last subkey to the first: the anomaly is a subkey missing after
  ; a later one was seen.
  (let [read (atom [])]
    (with-redefs [c/execute (fn [_ cql & _]
                              (let [k (second (re-find #"'(.+)'" cql))]
                                (swap! read conj k)
                                (when (#{"7_0" "7_1" "7_2"} k) [{:k k}])))]
      (is (= [7 [nil nil "7_2" "7_1" "7_0"]]
             (:value (client/invoke! (sq/->Client (atom true) {:session :s})
                                     {} {:f :read, :value 7}))))
      (is (= ["7_4" "7_3" "7_2" "7_1" "7_0"] @read)))))

(defn read-lags
  "For each read among the invocations ops, how many writes were invoked
  after the write of its key: 0 for the newest key, :early if that write
  was not invoked yet. The writes take keys 0, 1, 2... in order. A read of
  key 0 before any write is the window's start and is left out."
  [ops]
  (second (reduce (fn [[written lags] {:keys [f value]}]
                    (cond (= :write f)        [(inc written) lags]
                          (< value written)   [written (conj lags (- written 1 value))]
                          (= 0 value written) [written lags]
                          :else               [written (conj lags :early)]))
                  [0 []]
                  ops)))

(deftest read-window-test
  ; A read aims at any of the last 2n keys whose write was invoked, the
  ; newest included, and at no other. The window was filled when the lazy
  ; seq of writes was realized, a key ahead: with one writer no read aimed
  ; at a key that had a write.
  (doseq [c [2 10]] ; n = c / 2 writers
    (let [ops (->> (gt/simulate (gt/n+nemesis-context c)
                                (gen/clients (gen/limit 600 (:generator (sq/workload {:concurrency c}))))
                                (fn [_ op] (-> op (assoc :type :ok) (update :time + 50000000))))
                   (filter (comp #{:invoke} :type)))]
      (is (= (set (range c)) (set (read-lags ops))) (str c " clients")))))

(deftest needs-a-reader-test
  ; One client is a writer with no reader: the run would check nothing.
  (is (thrown? IllegalArgumentException (sq/workload {:concurrency 1})))
  ; Without --concurrency, as a caller other than the CLI may leave it.
  (is (instance? IllegalArgumentException
                 (try (sq/workload {}) (catch Exception e e)))))

(deftest rate-test
  ; --rate sets the pace: the donors' own stagger held it to 100 ops/s.
  (is (< 500 (rate 10 1000 (:generator (sq/workload {:concurrency 10}))))))
