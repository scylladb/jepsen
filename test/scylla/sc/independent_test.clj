(ns scylla.sc.independent-test
  (:require [clojure.test :refer [deftest is]]
            [jepsen [checker :as checker]
                    [generator :as gen]
                    [history :as h]
                    [store :as store]]
            [jepsen.generator.test :as gt]
            [scylla.sc.independent :as si]))

(def nodes ["n1" "n2" "n3"])

(defn rate
  "Invocations per second that generator g gives c clients under
  scylla.core's --rate stagger at hz, an op taking 1 ms, over 2 s."
  [c hz g]
  (->> (gt/simulate (gt/n+nemesis-context c)
                    (gen/clients (gen/time-limit 2 (gen/stagger (/ hz) g)))
                    (fn [_ op] (-> op (assoc :type :ok) (update :time + 1000000))))
       (filter (comp #{:invoke} :type))
       count
       (* 1/2)))

(defn ops-by-key
  "The invocations a client generator gives n clients, by independent key.
  An op takes 50 ms, so the clients of a key are busy together."
  [n gen]
  (->> (gt/simulate (gt/n+nemesis-context n)
                    (gen/clients gen)
                    (fn [_ op] (-> op (assoc :type :ok) (update :time + 50000000))))
       (filter (comp #{:invoke} :type))
       (group-by (comp first :value))))

(defn client-nodes
  "The nodes (process mod 3) whose clients invoked f among ops."
  [f ops]
  (->> ops (filter (comp #{f} :f)) (map #(mod (:process %) 3)) set))

(defn final-ops
  "The invocations of a workload's final generator on 10 clients, every
  read :ok, after its generator gave those clients n ops. Returns
  [main final]: the main phase's invocations by key, and the final ones."
  [w n]
  (let [main (ops-by-key 10 (gen/limit n (:generator w)))]
    [main
     (->> (gt/simulate (gt/n+nemesis-context 10)
                       (gen/clients (:final-generator w))
                       (fn [_ op] (-> op (assoc :type :ok) (update :time + 1000000))))
          (filter (comp #{:invoke} :type)))]))

(defn check
  "The :valid? of checker chk on ops, a history 1 ms apart, with the files
  checkers write in a temporary store."
  [chk ops]
  (let [dir (java.nio.file.Files/createTempDirectory
              "check" (make-array java.nio.file.attribute.FileAttribute 0))]
    (with-redefs [store/base-dir (str dir)]
      (->> ops
           (map-indexed (fn [i op] (assoc op :index i, :time (* i 1000000))))
           h/history
           (#(checker/check chk {:name "t", :start-time "0"} % {}))
           :valid?))))

(deftest final-reads-retry-test
  ; Right after the faults heal a client can be without its node: a key is
  ; read until a read is :ok. A key that cannot be read does not hold back
  ; the others, and the phase ends by itself.
  (let [tries (atom {})
        ops   (gt/simulate (gt/n+nemesis-context 12)
                           (gen/clients (si/final-reads (atom (sorted-set 0 1)) (constantly nil)))
                           (fn [_ op]
                             (let [k (first (:value op))
                                   n (get (swap! tries update k (fnil inc 0)) k)]
                               ; Key 0 never reads; key 1 does at its third try.
                               (-> op
                                   (assoc :type (if (and (= 1 k) (< 2 n)) :ok :fail))
                                   (update :time + 1000000)))))
        types (fn [k] (->> ops
                           (remove (comp #{:invoke} :type))
                           (filter (comp #{k} first :value))
                           (map :type)))]
    (is (= [:fail :fail :ok] (types 1)))
    (is (< 10 (count (types 0))))
    (is (every? #{:fail} (types 0)))
    ; A second between a failed read and the next read of that key.
    (is (every? #(<= 1e9 %)
                (->> ops
                     (filter #(and (= :invoke (:type %)) (= 0 (first (:value %)))))
                     (map :time)
                     (partition 2 1)
                     (map (fn [[a b]] (- b a))))))
    (is (< (:time (last ops)) 61e9))))

(deftest final-reads-first-fail-test
  ; The first read of every key fails, :fail or :info (a new process): a
  ; key waiting for its retry holds back no key behind it, and every key
  ; is read once more.
  (let [tries (atom {})
        ops   (gt/simulate (gt/n+nemesis-context 10)
                           (gen/clients (si/final-reads (atom (into (sorted-set) (range 1000)))
                                                        (constantly nil)))
                           (fn [_ op]
                             (let [k (first (:value op))
                                   n (get (swap! tries update k (fnil inc 0)) k)]
                               (-> op
                                   (assoc :type (cond (< 1 n)   :ok
                                                      (even? k) :fail
                                                      :else     :info))
                                   (update :time + 1000000)))))
        oks   (filter (comp #{:ok} :type) ops)]
    (is (= (range 1000) (sort (map (comp first :value) oks))))
    (is (< (:time (last ops)) 3e9))))

(deftest final-reads-many-keys-test
  ; A long run has thousands of keys. gen/any of a generator per key took
  ; 22 s of wall time for 5000 keys, and most of the minute for 8000.
  (let [t0  (System/nanoTime)
        ops (gt/simulate (gt/n+nemesis-context 10)
                         (gen/clients (si/final-reads (atom (into (sorted-set) (range 10000)))
                                                      (constantly nil)))
                         (fn [_ op] (-> op (assoc :type :ok) (update :time + 1000000))))]
    (is (= (range 10000) (sort (map (comp first :value) (filter (comp #{:ok} :type) ops)))))
    (is (< (- (System/nanoTime) t0) 10e9))))

(defn stub [r]
  (reify checker/Checker (check [_ _ _ _] r)))

(deftest final-read-required-test
  (let [check (fn [r history]
                (:valid? (checker/check (si/final-read-required (stub r)) {} history {})))
        final {:type :ok, :f :read, :final? true}]
    (is (true? (check {:valid? true} [final])))
    ; Neither a failed final read nor a read of the main phase counts.
    (is (= :unknown (check {:valid? true} [(assoc final :type :fail)])))
    (is (= :unknown (check {:valid? true} [{:type :ok, :f :read}])))
    ; A failed key stays failed.
    (is (false? (check {:valid? false} [])))))
