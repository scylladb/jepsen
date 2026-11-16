(ns scylla.sc.causal-reverse-test
  (:require [clojure.test :refer [deftest is]]
            [jepsen.generator :as gen]
            [jepsen.generator.test :as gt]
            [scylla.sc.causal-reverse :as cr]
            [scylla.sc.independent-test :refer [rate]]))

(deftest reads-repeat-test
  ; Jepsen 0.3.10's donor mixes a bare {:f :read}, a generator of one op:
  ; each key got one read and then only writes.
  (let [ops (->> (:generator (cr/workload {:nodes ["n1" "n2" "n3"]}))
                 (gen/limit 300)
                 (gt/perfect (gt/n+nemesis-context 3)))]
    (is (< 50 (count (filter (comp #{:read} :f) ops))))))

(deftest rate-test
  ; --rate sets the pace: the donor's own stagger held each key to 100 ops/s.
  (is (< 500 (rate 9 1000 (:generator (cr/workload {:nodes ["n1" "n2" "n3"]}))))))
