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

(defn simulate
  "The ops of a test's generator with 6 clients: a sleep takes its time, a
  log line none, any other op 1 ms."
  [opts]
  (gt/simulate (gt/n+nemesis-context 6)
               (:generator (core/scylla-test opts))
               (fn [_ op]
                 (case (:type op)
                   :sleep (update op :time + (long (* 1e9 (:value op))))
                   :log   op
                   (-> op (assoc :type :ok) (update :time + 1000000))))))

(deftest final-reads-wait-test
  ; The wait and the final reads were one phase: the sleep held one thread and
  ; the reads began at once, on a cluster that had just been healed.
  (let [final (drop-while (comp not #{:log} :type) (simulate opts))]
    (is (<= (+ (:time (first final)) 10e9)
            (:time (first (filter (comp #{:invoke} :type) final)))))))

(deftest first-fault-wait-test
  ; The faults began with the first client operation: a kill of every node
  ; could come before any write was acknowledged.
  (let [ops   (simulate (assoc opts :nemesis [:partition], :time-limit 20))
        fault (first (filter #(and (= :nemesis (:process %)) (= :info (:type %))) ops))]
    (is (< (:time (first (filter (comp #{:invoke} :type) ops))) 5e9))
    (is (<= 5e9 (:time fault)))
    ; With no fault there is nothing to wait for.
    (is (not-any? (comp #{:sleep} :type)
                  (take-while (comp not #{:log} :type) (simulate opts))))))

(deftest sc-tiers-test
  ; test-all-sc runs the hunt's workloads and sc-set. The other ported ones
  ; add coverage more than power to find a bug, and run only when named;
  ; they still get the SC keyspace.
  (let [all (core/all-sc-tests (assoc opts :workload nil, :test-count 1, :concurrency 30))]
    (is (= [:sc-register :sc-wr-register :sc-list-append :sc-batch-isolation :sc-set]
           (map :workload all)))
    (is (every? :sc-keyspace? all)))
  (doseq [w [:sc-causal-reverse :sc-sequential :sc-long-fork :sc-multi-key-acid]]
    (is (:sc-keyspace? (core/scylla-test (assoc opts :workload w, :concurrency 30))) w)))

(deftest lazyfs-needs-no-install-test
  ; scylla.db, which installs Scylla, has no lazyfs: the kill would lose
  ; nothing and the run pass for no reason.
  (is (re-find #"--lazyfs needs --no-install-scylla"
               (try (core/scylla-test {:lazyfs true, :install-scylla true, :workload :sc-set})
                    ""
                    (catch Throwable e (str (.getMessage e)))))))
