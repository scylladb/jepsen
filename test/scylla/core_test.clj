(ns scylla.core-test
  (:require [clojure.java.io :as io]
            [clojure.test :refer [deftest is]]
            [jepsen [checker :as checker]
                    [store :as store]]
            [jepsen.generator.test :as gt]
            [scylla.core :as core]))

(def opts
  {:workload :batch-set, :nemesis [], :time-limit 1, :rate 10, :nemesis-interval 10,
   :partition-targets [:majority], :nodes ["n1" "n2" "n3"], :install-scylla false})

(deftest install-scylla-log-checker-test
  ; checker/noop returns nil, which checker/compose throws on: every run that
  ; installed Scylla ended :valid? :unknown.
  (let [t (core/scylla-test (assoc opts :install-scylla true, :version "x"))]
    (is (true? (:valid? (checker/check (get-in t [:checker :checkers :log]) {} [] {}))))))

(deftest log-checker-test
  ; Each node's journal, as Jepsen stores it. checker/log-file-pattern
  ; passes a node whose file is missing: that node was not checked.
  (let [check (fn [logs]
                (let [dir (.toFile (java.nio.file.Files/createTempDirectory
                                     "log-checker" (make-array java.nio.file.attribute.FileAttribute 0)))
                      t   {:name "t", :start-time "0", :nodes ["n1" "n2"]}]
                  (with-redefs [store/base-dir (str dir)]
                    (doseq [[node text] logs]
                      (let [f (store/path t node "scylla-jepsen.log")]
                        (io/make-parents f)
                        (spit f text)))
                    (:valid? (checker/check (get-in (core/scylla-test opts) [:checker :checkers :log])
                                            t [] {})))))]
    (is (true? (check {"n1" "init - serving\n", "n2" "init - serving\n"})))
    (is (false? (check {"n1" "init - serving\n", "n2" "Aborting on shard 0.\n"})))
    (is (= :unknown (check {"n1" "init - serving\n"})))
    ; A crash on one node fails the run whatever the other one shows.
    (is (false? (check {"n1" "Aborting on shard 0.\n"})))))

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
