(ns scylla.sc.multi-key-acid-test
  (:require [clojure.test :refer [deftest is]]
            [jepsen [client :as client]
                    [generator :as gen]
                    [independent :as independent]]
            [jepsen.generator.test :as gt]
            [knossos.model :as model]
            [scylla.sc.client :as c]
            [scylla.sc.multi-key-acid :as mka]
            [scylla.sc.independent-test :as it]))

(deftest every-key-reads-and-writes-test
  ; 12 clients are two key groups. Jepsen 0.3.10's gen/reserve counts threads
  ; from 0, so the second group's key was written and never read.
  (let [by-key (it/ops-by-key 12 (gen/limit 600 (:generator (mka/workload {:nodes it/nodes}))))]
    (is (= [0 1] (sort (keys by-key))))
    (doseq [[k ops] by-key, f [:read :write]]
      (is (= #{0 1 2} (it/client-nodes f ops)) (str "key " k " " f)))))

(deftest info-keeps-key-test
  ; A write that times out is :info, and its client goes on as a new
  ; process. With a limit of one process per client, the first :info ended
  ; the key for every client.
  (let [infos (atom 0)
        ops   (gt/simulate (gt/n+nemesis-context 6)
                           (gen/clients (gen/limit 100 (:generator (mka/workload {:nodes it/nodes}))))
                           (fn [_ op]
                             (-> op
                                 (assoc :type (if (and (= :write (:f op)) (<= (swap! infos inc) 3))
                                                :info
                                                :ok))
                                 (update :time + 50000000))))]
    (is (= 3 (count (filter (comp #{:info} :type) ops))))
    (is (= #{0} (set (map (comp first :value) (filter (comp #{:invoke} :type) ops)))))))

(deftest txn-cql-test
  (is (= "SELECT id, val FROM jepsen_sc.multi_key_acid WHERE ik = 5 AND id IN (2, 0)"
         (mka/txn-cql 5 [[:r 2 nil] [:r 0 nil]])))
  (is (= (str "BEGIN BATCH "
              "INSERT INTO jepsen_sc.multi_key_acid (ik, id, val) VALUES (5, 1, 3); "
              "INSERT INTO jepsen_sc.multi_key_acid (ik, id, val) VALUES (5, 2, 0); "
              "APPLY BATCH")
         (mka/txn-cql 5 [[:w 1 3] [:w 2 0]]))))

(deftest model-test
  (let [m0 (mka/multi-register {0 -1, 1 -1, 2 -1})
        m1 (model/step m0 {:value [[:w 0 3] [:w 1 4]]})]
    (is (not (model/inconsistent? (model/step m0 {:value [[:r 0 -1] [:r 2 -1]]}))))
    ; An unwritten row reads -1, so a lost write cannot hide behind nil.
    (is (model/inconsistent? (model/step m0 {:value [[:r 0 3]]})))
    (is (not (model/inconsistent? (model/step m1 {:value [[:r 0 3] [:r 1 4] [:r 2 -1]]}))))
    (is (model/inconsistent? (model/step m1 {:value [[:r 0 -1]]})))))

(deftest read-test
  ; A register with no row reads -1, the model's initial value: read as nil
  ; it would be legal at any time and hide a lost write.
  (with-redefs [c/execute (fn [& _] [{:id 0, :val 3}])]
    (is (= [5 [[:r 0 3] [:r 2 -1]]]
           (:value (client/invoke! (mka/->Client (atom true) {:session :s})
                                   {} {:f :read, :value (independent/tuple 5 [[:r 0 nil] [:r 2 nil]])}))))))
