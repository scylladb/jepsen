(ns scylla.core
  "Combines dbs, nemeses, and workloads to build Jepsen tests. Also includes a
  CLI runner."
  (:require [clojure [pprint :refer :all]
             [string :as str]]
            [clojure.java.io :as io]
            [clojure.java.jmx :as jmx]
            [clojure.set :as set]
            [clojure.tools.logging :refer [info]]
            [jepsen
             [checker   :as checker]
             [cli       :as cli]
             [client    :as client]
             [util      :as util :refer [meh timeout parse-long]]
             [control   :as c :refer [| lit]]
             [generator :as gen]
             [tests     :as tests]]
            [jepsen.control [net :as net]]
            [jepsen.net :as jnet]
            [jepsen.os.debian :as debian]
            [scylla [batch          :as batch]
                    [batch-return   :as batch-return]
                    [cas-register   :as cas-register]
                    [client         :as sc]
                    [counter        :as counter]
                    [db             :as db]
                    [list-append    :as list-append]
                    [mv             :as mv]
                    [nemesis        :as nemesis]
                    [wr-register    :as wr-register]
                    [write-isolation :as write-isolation]]
            [scylla.collections [map :as cmap]
                                [set :as cset]]
            [scylla.sc [batch-isolation :as sc-batch-isolation]
                       [causal-reverse :as sc-causal-reverse]
                       [db :as sc-db]
                       [list-append :as sc-list-append]
                       [long-fork :as sc-long-fork]
                       [multi-key-acid :as sc-multi-key-acid]
                       [register :as sc-register]
                       [sequential :as sc-sequential]
                       [set :as sc-set]
                       [wr-register :as sc-wr-register]]
            [qbits.commons.enum])
  (:import (com.datastax.driver.core ConsistencyLevel)))

(def workloads
  "A map of workload names to functions that can take opts and construct
  workloads."
  {:batch-set       batch/set-workload
   :batch-return    batch-return/workload
   :cas-register    cas-register/workload
   :counter         counter/workload
   :cmap            cmap/workload
   :list-append     list-append/workload
   :mv              mv/workload
   :none            (fn [opts]
                      {:generator (gen/delay (:time-limit opts)
                                             nil)
                       :client    client/noop
                       :checker   (checker/unbridled-optimism)})
   :cset            cset/workload
   :sc-batch-isolation sc-batch-isolation/workload
   :sc-causal-reverse sc-causal-reverse/workload
   :sc-list-append  sc-list-append/workload
   :sc-long-fork    sc-long-fork/workload
   :sc-multi-key-acid sc-multi-key-acid/workload
   :sc-register     sc-register/workload
   :sc-sequential   sc-sequential/workload
   :sc-set          sc-set/workload
   :sc-wr-register  sc-wr-register/workload
   :wr-register     wr-register/workload
   :write-isolation              write-isolation/workload
   :write-isolation-single-row   write-isolation/single-row-workload
   :write-isolation-single-write write-isolation/single-write-workload})

(def standard-workloads
  "The workload names we run for test-all by default."
  [:cas-register
   :counter
   :cmap
   :cset
   ; :mv ; exclude mv workload from test-all command, because it supposed to fail.
   :write-isolation
   :list-append
   :wr-register])

(def sc-workloads
  "The Strong Consistency workloads test-all-sc runs. No bank: a transfer is
  a read-modify-write that needs CAS or a counter to be atomic, and SC
  rejects both (see README)."
  [:sc-register
   :sc-wr-register
   :sc-list-append
   :sc-batch-isolation
   ; Ported from jepsen.yugabyte.set; see README.
   :sc-set])

(def sc-extra-workloads
  "SC workloads ported from other Jepsen suites that add coverage more than
  power to find a bug: run only with --workload (see README)."
  [:sc-causal-reverse
   :sc-sequential
   :sc-long-fork
   :sc-multi-key-acid])

(def nemeses
  "Types of faults a nemesis can create."
   #{:pause :kill :restart :partition :packet :clock :decommission :remove :repair :rf :schema})

(def standard-nemeses
  "Combinations of nemeses for tests"
  [[]
   [:pause]
   [:kill]
   [:partition]
   [:membership]
   [:pause :kill :partition :clock :membership]])

(def special-nemeses
  "A map of special nemesis names to collections of faults"
  {:none       []
   :membership [:decommission :remove :repair]
   :all        [:pause :kill :partition :clock :membership]})

(defn parse-nemesis-spec
  "Takes a comma-separated nemesis string and returns a collection of keyword
  faults."
  [spec]
  (->> (str/split spec #",")
       (map keyword)
       (mapcat #(get special-nemeses % [%]))))

(defn scaled
  "Applies a scaling factor to a number - used for durations
  throughout testing to easily scale the run time of the whole
  test suite. Accepts doubles."
  [v]
  (let [factor (or (some-> (System/getenv "JEPSEN_SCALE") (Double/parseDouble))
                   1)]
    (Math/ceil (* v factor))))

(defn safe-mostly-small-nonempty-subset
  "Returns a subset of the given collection, with a logarithmically decreasing
  probability of selecting more elements. Always selects at least one element.

  TODO: Also does DNS lookups? This is... not at all what it claims to be!
  --aphyr

      (->> #(mostly-small-nonempty-subset [1 2 3 4 5])
           repeatedly
           (map count)
           (take 10000)
           frequencies
           sort)
      ; => ([1 3824] [2 2340] [3 1595] [4 1266] [5 975])"
  [xs test]
  (-> xs
      count
      inc
      Math/log
      rand
      Math/exp
      long
      (take (shuffle xs))
      set
      (set/difference @(:bootstrap test))
      (#(map (comp db/dns-resolve name) %))
      set
      (set/difference @(:decommission test))
      shuffle))

; TODO: some tests intersperse
; (sgen/conductor :replayer (gen/once {:type :info :f :replay}))
; with their generators. As far as I can tell, this code doesn't actually
; *work*, but we should figure out what replayer does and maybe make a nemesis
; for it.

(def logging-overrides
  "Configures per-logger logging levels"
  {"com.datastax.driver.core.Connection"   :error
   "com.datastax.driver.core.ClockFactory" :error
   "com.datastax.driver.core.Session"      :error
   "com.datastax.driver.core.ControlConnection" :off
   "com.datastax.driver.core.Cluster"      :warn
   "com.datastax.driver.core.policies.RoundRobinPolicy" :error
   })

(defn scylla-test
  "Takes test options from the CLI, all-tests, etc, and constructs a Jepsen
  test map."
  [opts]
  ; Only scylla.sc.db drops un-fsynced writes; without it --lazyfs would
  ; lose nothing and the run pass for no reason.
  (when (and (:lazyfs opts) (:install-scylla opts))
    (throw (IllegalArgumentException. "--lazyfs needs --no-install-scylla")))
  (let [workload ((workloads (:workload opts)) opts)
        db       (if (:install-scylla opts)
                   (db/db (:version opts))
                   (sc-db/db))
        nemesis  (nemesis/package
                   {:db         db
                    :faults     (set (:nemesis opts))
                    :partition  {:targets (:partition-targets opts)}
                    ; Unset: Jepsen's default, any of the specs below or a
                    ; random subset.
                    :kill       (when-let [t (:kill-targets opts)] {:targets t})
                    ; One netem behavior at a time, at Jepsen's defaults.
                    :packet     {:behaviors (mapv (partial apply hash-map)
                                                  jnet/all-packet-behaviors)}
                    :interval  (:nemesis-interval opts)})
        generator (->> (:generator workload)
                       (gen/stagger (/ (:rate opts)))
                       ; As jepsen.yugabyte.core: a fault at the first
                       ; operation finds no acknowledged write to lose.
                       (gen/nemesis (when-let [g (:generator nemesis)]
                                      (gen/phases (gen/sleep 5) g)))
                       (gen/time-limit (:time-limit opts)))
        ; The nemesis final generator heals and re-adds removed nodes, with or
        ; without a workload final phase.
        ; Each a phase of its own: in one phase the sleep would hold one
        ; thread and the final reads begin at once.
        generator (apply gen/phases generator
                         (gen/nemesis (:final-generator nemesis))
                         (when-let [fg (:final-generator workload)]
                           [(gen/log "Waiting for cluster to recover")
                            (gen/sleep 10)
                            (gen/clients fg)]))
        checker (checker/compose
                  {:perf        (checker/perf {:nemeses (:perf nemesis)})
                   :clock       (checker/clock-plot)
                   :stats       (checker/stats)
                   :exceptions  (checker/unhandled-exceptions)
                   ; Every SC bug so far showed in node logs first. Only
                   ; scylla.sc.db exports this test's journal.
                   :log         (if (:install-scylla opts)
                                  (checker/unbridled-optimism)
                                  (sc-db/log-checker))
                   :workload    (:checker workload)})]
    (merge tests/noop-test
           opts
           (dissoc workload :generator :final-generator) ; These we handle
           {:checker      checker
            ; scylla.sc.db creates the SC keyspace only for these.
            :sc-keyspace? (boolean (some #{(:workload opts)}
                                         (concat sc-workloads sc-extra-workloads)))
            :name         (str (name (:workload opts))
                               (when (:lwt opts) " lwt")
                               (when (:lazyfs opts) " lazyfs")
                               (when-let [wc (:write-consistency opts)]
                                 (str " wc:"  (name wc)))
                               (when-let [wsc (:write-serial-consistency opts)]
                                 (str " wsc:" (name wsc)))
                               (when-let [rc (:read-consistency opts)]
                                 (str " rc:"  (name rc)))
                               (when-let [t (:kill-targets opts)]
                                 (str " kill@" (str/join "," (map name t))))
                               ; The nemesis last: docker/bin/hunt-rows reads it there.
                               (when-let [n(:nemesis opts)]
                                 (str " " (str/join "," (map name n))
                                      (when (not= [:majority] (:partition-targets opts))
                                        (str "@" (str/join "," (map name (:partition-targets opts))))))))
            :os           debian/os
            :db           db
            :nemesis      (:nemesis nemesis)
            :logging      {:overrides logging-overrides}
            :bootstrap    (atom #{}) ; TODO: remove me
            :decommission (atom #{}) ; TODO: remove me
            :nonserializable-keys [:conductors] ; TODO: remove me
            :generator    generator
            :pure-generators true})))

(def consistency-levels
  "A set of keyword consistency levels the C* driver supports."
  (set (keys (qbits.commons.enum/enum->map ConsistencyLevel))))

(def cli-opts
  "Options for test runners."
  [[nil "--compaction-strategy CLASS" "What compaction strategy should we use for tables?"
    :default "SizeTieredCompactionStrategy"]

   [nil "--[no-]fuzz-timestamps" "If set, randomly fuzz timestamps to simulate behavior in a cluster without perfect clocks."
    :default  true]

   [nil "--[no-]hinted-handoff" "Enable or disable hinted handoff."
    :default true]

   [nil "--key-count INT" "For the append test, how many keys should we test at once?"
    :parse-fn parse-long
    :validate [pos? "must be positive"]]

   [nil "--[no-]install-scylla" "Install and configure ScyllaDB during tests. With --no-install-scylla the cluster is taken as it is (scylla.sc.db): Scylla is not installed or configured, so --hinted-handoff, --phi-level, --logger-log-level and --trace-cql have no effect, the workloads' keyspaces are dropped before each run, and data files are deleted only on a node the membership nemesis left decommissioned."
    :default true]

   [nil "--lazyfs" "With --no-install-scylla: the nodes' /var/lib/scylla is a lazyfs mount (the local Docker nodes started with JEPSEN_LAZYFS=1), and the kill fault also drops every write the node did not fsync."
    :default false]

   [nil "--local-deb FILE" "If given, installs the local .deb file on top of the existing Scylla installation."]

   [nil "--local-scylla-bin FILE" (str "If provided, uploads the local file to each DB node, replacing " db/scylla-bin ". Helpful for testing development builds.")]

   [nil "--logger-log-level LOGGER_AND_LEVEL" "Configures Scylla's server-side logging facilities. Try, for example, --logger-log-level storage_proxy=trace."
    :default   []
    :assoc-fn (fn [m k v] (update m k conj v))]

   [nil "--[no-]lwt" "Enables or disables LWT for some workloads."
    :default true]

   [nil "--max-txn-length INT" "What's the most operations we can execute per transaction?"
    :default  5
    :parse-fn parse-long
    :validate [pos? "must be positive"]]

   [nil "--max-writes-per-key INT" "How many writes can we perform to any single key, for append tests?"
    :default  128
    :parse-fn parse-long
    :validate [pos? "must be positive"]]

   [nil "--nemesis FAULTS" "A comma-separated list of nemesis faults to enable"
    :parse-fn parse-nemesis-spec
    :validate [(partial every? (into nemeses (keys special-nemeses)))
               (str "Faults must be one of " nemeses " or "
                    (cli/one-of special-nemeses))]]

   [nil "--partition-targets TARGETS" "Comma-separated partition specs to pick from: one, minority-third, majority, majorities-ring."
    :default  [:majority]
    :parse-fn #(mapv keyword (str/split % #","))
    :validate [(partial every? #{:one :minority-third :majority :majorities-ring})
               "must be one, minority-third, majority or majorities-ring"]]

   [nil "--kill-targets TARGETS" "Comma-separated node specs the kill fault picks from: one, minority-third, minority, majority, all. Default: any of them, or a random subset."
    :parse-fn #(mapv keyword (str/split % #","))
    :validate [(partial every? #{:one :minority-third :minority :majority :all})
               "must be one, minority-third, minority, majority or all"]]

   [nil "--nemesis-interval SECONDS" "How long to wait between nemesis faults."
    :default  10
    :parse-fn read-string
    :validate [#(and (number? %) (pos? %)) "must be a positive number"]]

   [nil "--partition-count NUM" "How many partitions should we spread operations across?"
    :default 1
    :parse-fn parse-long
    :validate [pos? "must be positive"]]

   [nil "--phi-level LEVEL" "What value should we use for the phi-accrual failure detector? Higher numbers slow down transitions during partitions."
    :default 2]

   [nil "--[no-]quantize-timestamps" "If set, quantizes timestamps to make collisions more likely."
    :default true]

   ["-r" "--rate HZ" "Approximate number of requests per second, over all client threads"
    :default 10
    :parse-fn read-string
    :validate [#(and (number? %) (pos? %)) "must be a positive number"]]

   [nil "--read-consistency LEVEL" "What consistency level should we set for reads?"
    :parse-fn keyword
    :validate [consistency-levels (cli/one-of consistency-levels)]]

   [nil "--read-serial-consistency LEVEL"
    "What *serial* consistency level should we set for reads? The C* Java driver docs say this is ignored, but it might actually be used in Scylla?"
    :parse-fn keyword
    :validate [consistency-levels (cli/one-of consistency-levels)]]

   [nil "--[no-]sc" "Create the keyspace of the scylla.sc.* workloads as a Strong Consistency keyspace (consistency = 'global'). --no-sc gives the same keyspace eventually consistent, for canary runs."
    :default true]

   [nil "--retry POLICY" "What kind of retry policy should we have the client use?"
    :default :default
    :parse-fn keyword
    :validate [#{:default :never} "Should be either default or never."]]

   [nil "--table-count NUM" "How many tables should we spread operations across?"
    :default 1
    :parse-fn parse-long
    :validate [pos? "must be positive"]]

   [nil "--trace-cql" "If set, logs executed CQL statements to `trace.cql`."]

   ["-v" "--version VERSION" "What version of Scylla should we test?"
    :default "4.2"]

   ["-w" "--workload NAME" "What workload should we run?"
    :parse-fn keyword
    :validate [workloads (cli/one-of workloads)]]

   [nil "--write-consistency LEVEL"
    "What consistency level should we set for writes?"
    :parse-fn keyword
    :validate [consistency-levels (cli/one-of consistency-levels)]]

   [nil "--write-serial-consistency LEVEL"
    "What *serial* consistency level should we set for writes?"
    :parse-fn keyword
    :validate [consistency-levels (cli/one-of consistency-levels)]]])

(defn all-tests
  "Takes parsed CLI options and constructs a sequence of test options, by
  combining all workloads and nemeses."
  [opts]
  (let [nemeses     (if-let [n (:nemesis opts)]  [n] standard-nemeses)
        workloads   (let [w (:workload opts)]
                      (cond (nil? w)        standard-workloads
                            (sequential? w) w
                            true            [w]))
        counts      (range (:test-count opts))]
    (->> (for [i counts, n nemeses, w workloads]
           (assoc opts :nemesis n :workload w))
         (map scylla-test))))

(defn all-sc-tests
  "all-tests over the SC workloads: `test-all-sc`. Always as with
  --no-install-scylla: installing rewrites scylla.yaml, which drops the SC
  feature flag, and scylla.db never creates the SC keyspace. A workload or
  nemesis given on the CLI narrows the matrix as in test-all."
  [opts]
  (all-tests (-> opts
                 (assoc :install-scylla false)
                 (update :workload #(or % sc-workloads)))))

(defn -main
  "Handles CLI args."
  [& args]
  (cli/run! (merge (cli/test-all-cmd {:tests-fn all-tests
                                      :opt-spec cli-opts})
                   (set/rename-keys (cli/test-all-cmd {:tests-fn all-sc-tests
                                                       :opt-spec cli-opts})
                                    {"test-all" "test-all-sc"})
                   (cli/single-test-cmd {:test-fn  scylla-test
                                         :opt-spec cli-opts})
                   (cli/serve-cmd))
            args))
