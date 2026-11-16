(ns scylla.sc.causal-reverse
  "jepsen.tests.causal-reverse on a Strong Consistency table: blind inserts
  of unique elements into a set, reads of the whole set. If a read sees w2
  but not w1, and w1 completed before w2 began, strict serializability is
  broken. The donor reads several keys in one transaction; here the keys
  are the clustering rows of one partition, so a read is one atomic
  single-partition SELECT. Client: scylla.sc.set."
  (:require [jepsen [generator :as gen]
                    [independent :as independent]]
            [jepsen.tests.causal-reverse :as cr]
            [scylla.sc.set :as set]))

(defn workload
  "The donor's checker, without the perf checker its workload adds
  (scylla.core has one), and its generator with the reads repeated: in
  Jepsen 0.3.10 it mixes a bare {:f :read}, which yields one read per key.
  Without its stagger of 100 ops/s per key: --rate sets the pace."
  [opts]
  {:client    (set/->Client (atom false) nil)
   :checker   (independent/checker (cr/checker))
   :generator (let [writes (map (fn [x] {:f :write, :value x}) (range))]
                (independent/concurrent-generator
                  (count (:nodes opts))
                  (range)
                  (fn [_k]
                    (->> (gen/mix [(gen/repeat {:f :read}) writes])
                         (gen/limit (:per-key-limit opts 500))))))})
