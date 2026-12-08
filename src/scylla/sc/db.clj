(ns scylla.sc.db
  "A DB for clusters somebody else installed and configured, such as the
  local Docker nodes. It drops the workloads' keyspaces before each run. It
  deletes data files only of a node the membership nemesis left
  decommissioned, and then points that node's seeds at the other nodes in
  scylla.yaml; otherwise it only starts, stops, kills and pauses Scylla, and
  knows where the log is.

  Selected by --no-install-scylla (scylla.core). scylla.db stays for runs
  that install and re-form the cluster themselves."
  (:require [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
            [jepsen [checker :as checker]
                    [control :as c]
                    [db :as db]
                    [store :as store]
                    [util :as util :refer [meh]]]
            [jepsen.control [util :as cu]]
            [jepsen.lazyfs :as lazyfs]
            [scylla [db :as sdb]]
            [scylla.sc [client :as sc]]
            [slingshot.slingshot :refer [try+ throw+]]))

(def keyspace
  "The keyspace every scylla.sc.* workload creates its tables in."
  "jepsen_sc")

(defn create-keyspace-cql
  "CREATE KEYSPACE for the workloads: NetworkTopologyStrategy, RF 3, tablets.
  Strongly consistent with --sc (the default), eventually consistent with
  --no-sc, which is the canary: the same workload must then fail."
  [test]
  (str "CREATE KEYSPACE IF NOT EXISTS " keyspace
       " WITH replication = {'class': 'NetworkTopologyStrategy',"
       " 'replication_factor': 3}"
       (when (:sc test) " AND consistency = 'global'")
       " AND tablets = {'initial': 32}"))

(def ec-keyspace
  "The keyspace the workloads outside scylla.sc create for themselves."
  "jepsen_keyspace")

(defn create-keyspace!
  "Drops and creates the keyspace via `node`, so every run starts with no
  rows and with the consistency this run asked for (data outlives a test,
  and IF NOT EXISTS would keep the previous run's SC or EC keyspace). DDL,
  so retried while the cluster settles.

  It is created only for the scylla.sc.* workloads (:sc-keyspace?): the
  others never use it, and on a cluster without the SC feature flag creating
  it fails. It is dropped for every run, so a fault never acts on the
  keyspace of an earlier test.

  The other workloads' keyspace is dropped too. They create it and its
  tables IF NOT EXISTS and nothing here wipes the data between tests, so a
  second run on the same cluster would start on the rows of the first: a
  counter at its old count, a list with elements this history never
  appended."
  [test node]
  (let [conn (sc/open test node)]
    (try (sc/retry-each
           (sc/execute (:session conn) (str "DROP KEYSPACE IF EXISTS " keyspace))
           (sc/execute (:session conn) (str "DROP KEYSPACE IF EXISTS " ec-keyspace)))
         (when (:sc-keyspace? test)
           (info "creating keyspace:" (create-keyspace-cql test))
           (sc/retry-each
             (sc/execute (:session conn) (create-keyspace-cql test))))
         (finally (sc/close! conn)))))

(def log-file
  "Scylla logs to journald on the nodes; we export the
  unit's journal here for Jepsen to download."
  "/var/log/scylla-jepsen.log")

(def cursor-file
  "The journal cursor at the end of setup!: log-files exports only what
  Scylla logged after it, so a crash of an earlier test on these
  long-lived nodes is not this test's."
  "/var/log/scylla-jepsen.cursor")

(def bad-log-pattern
  "Lines that fail a run when found in log-file (checker/log-file-pattern,
  as the etcd and Redis suites use it): crashes (scylla.db/crash-pattern,
  which the restart check uses too), and the signatures of the SC bugs
  found so far (\"committed entries are missing\": SCYLLADB-6011,
  SCYLLADB-5657). A start refused for scylla.db/join-refused is the
  harness starting a node that left, not a Scylla failure."
  (str sdb/crash-pattern
       "|committed entries are missing"
       "|Startup failed(?!.*(?:" sdb/join-refused "))"))

(def stored-logs
  "The files log-files exports, by the name Jepsen stores each under in the
  node's directory. Without names Jepsen keeps the part of each path past
  the directories they all share, so the names would follow the remote
  directories."
  {log-file       "scylla-jepsen.log"
   sdb/repair-log "jepsen-repair.log"})

(defn log-checker
  "checker/log-file-pattern with bad-log-pattern over each node's journal.
  It passes a node whose file is missing; that node was not checked, so the
  run is :unknown, unless another node's journal fails it."
  []
  (let [file (stored-logs log-file)
        chk  (checker/log-file-pattern bad-log-pattern file)]
    (reify checker/Checker
      (check [_ test history opts]
        (let [r       (checker/check chk test history opts)
              missing (remove #(.exists (store/path test % file)) (:nodes test))]
          (cond-> r
            (and (true? (:valid? r)) (seq missing))
            (assoc :valid? :unknown, :missing (vec missing))))))))

(def lazyfs
  "With --lazyfs, the mount the local Docker nodes put over /var/lib/scylla
  (JEPSEN_LAZYFS=1): its fifo takes the command that drops un-fsynced
  writes."
  (lazyfs/lazyfs "/var/lib/scylla"))

(defn- check-lazyfs!
  "With --lazyfs, fails setup unless the data directory is a lazyfs mount
  with its fifo: a kill would otherwise lose nothing and the run pass for no
  reason."
  [test]
  (when (:lazyfs test)
    ; --target: where the directory is no mount point, the file system it is
    ; in. findmnt of the directory alone exits 1 there.
    (let [fs (str/trim (c/exec :findmnt :-n :-o :FSTYPE :--target (:dir lazyfs)))]
      (when (not= "fuse.lazyfs" fs)
        (throw+ {:type ::not-lazyfs, :dir (:dir lazyfs), :fstype fs})))
    (try+ (c/exec :test :-p (:fifo lazyfs))
          (catch [:exit 1] _
            (throw+ {:type ::no-lazyfs-fifo, :fifo (:fifo lazyfs)})))))

(defn- signal!
  "Sends sig to the scylla server process, if any. Not cu/grepkill!: its
  pgrep -f also matches its own pipeline's child before it execs xargs, so
  xargs can SIGSTOP itself and the ssh call hangs forever. Not pkill -x
  scylla either: that also hits `scylla nodetool`."
  [sig]
  ; systemd 252 parses only upper case: -s kill fails, exit 1.
  (try+ (c/exec :systemctl :kill :--kill-whom=main :-s (str/upper-case (name sig)) :scylla-server)
        (catch [:exit 1] {:keys [err]}
          ; A stopped server's unit is often garbage-collected: not loaded.
          (when-not (re-find #"No main process|not loaded" err)
            (throw+)))))

(defn db
  "A Jepsen DB over an already-provisioned ScyllaDB cluster."
  []
  (reify db/DB
    (setup! [this test node]
      ; Undo a previous membership nemesis, which hides the binary.
      (sdb/enable!)
      (c/su (check-lazyfs! test))
      ; First boot of a fresh cluster must be one node at a time.
      (sdb/wait-for-previous test node sc/await-open)
      (let [t1 (util/linear-time-nanos)]
        (try+ (db/start! this test node)
              (catch [:exit 1] _
                ; The membership nemesis can end a test with a node
                ; decommissioned, or banned after a cancelled join; Scylla
                ; only lets it rejoin with no data.
                ; Shutdown output can follow the line: read well past it.
                (if (re-find sdb/join-refused
                             (c/su (c/exec :journalctl :-u :scylla-server
                                           :-n 500 :--no-pager)))
                  (do (info node "left decommissioned; wiping to rejoin")
                      (sdb/wipe! this test node)
                      (sdb/rejoin-seeds! test node)
                      (db/start! this test node))
                  (throw+))))
        (sc/close! (sc/await-open test node))
        (sdb/mark-journal! cursor-file)
        (info "Scylla up in"
              (float (util/nanos->secs (- (util/linear-time-nanos) t1)))
              "seconds"))
      ; Nodes come up in order, so when the last one is up they all are,
      ; and an RF 3 keyspace with tablets can be created.
      (when (= node (last (:nodes test)))
        (create-keyspace! test node)))

    (teardown! [this test node]
      ; Config and data outlive the test. Jepsen itself kills the process
      ; before collecting logs (jepsen.core/snarf-logs!) unless the test is
      ; run with --leave-db-running; the next setup! starts it again.
      (info node "leaving ScyllaDB alone"))

    db/LogFiles
    (log-files [db test node]
      ; Jepsen collects logs before teardown!, so the export happens here.
      ; Not --cursor-file: it moves the cursor to the end, so a second
      ; export would be empty and pass the :log checker. Without a cursor
      ; file this is the whole journal. A failed export leaves no file, so
      ; the :log checker calls the node unchecked, not clean.
      (meh (c/su (c/exec :sh :-c
                         (str "c=$(cat " cursor-file " 2>/dev/null);"
                              " journalctl -u scylla-server --no-pager -q"
                              " ${c:+--after-cursor=\"$c\"} > "
                              log-file " || rm -f " log-file "; touch " sdb/repair-log))))
      stored-logs)

    db/Process
    (start! [_ test node]
      ; A wiped, disable!d node is out of the cluster: the kill fault's
      ; :start must not bring it back (nor crash on the missing binary).
      (if (cu/exists? sdb/scylla-bin)
        (do (info node "starting ScyllaDB")
            (c/su (c/exec :service :scylla-server :start)))
        (info node "not starting ScyllaDB: disabled")))

    (kill! [_ test node]
      (info node "killing ScyllaDB")
      (c/su
        (signal! :kill)
        (try+ (c/exec :service :scylla-server :stop)
              (catch [:exit 1] e)
              (catch [:exit 5] e))
        ; The process is gone: drop what it wrote but did not fsync, as a
        ; power loss would. Not lazyfs/lose-unfsynced-writes!: it times out
        ; only here, and its echo, left blocked on the node, would clear a
        ; later lazyfs's cache under a running Scylla.
        ; The result is this node's value in the kill op: lazyfs took the
        ; command or not (nothing reports the drop itself). A failure is
        ; not thrown: Jepsen also kills before it downloads the logs, and
        ; would lose them and the analysis. Without the fifo the echo would
        ; make a plain file and lose nothing.
        (when (:lazyfs test)
          (info node "losing un-fsynced writes")
          (try+ (c/exec :timeout 5 :sh :-c
                        (str "test -p " (:fifo lazyfs)
                             " && echo lazyfs::clear-cache > " (:fifo lazyfs)))
                :clear-cache-sent
                (catch [:type :jepsen.control/nonzero-exit] {:keys [exit]}
                  (warn node "lazyfs did not take clear-cache, exit" exit)
                  [:clear-cache-not-sent exit])))))

    db/Pause
    (pause! [_ test node]
      (c/su (signal! :stop)))

    (resume! [_ test node]
      (c/su (signal! :cont)))))
