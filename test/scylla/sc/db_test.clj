(ns scylla.sc.db-test
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is]]
            [jepsen [control :as c]
                    [db :as jdb]]
            [jepsen.control.core :as cc]
            [scylla [db :as sdb]]
            [scylla.sc.db :as db]
            [slingshot.slingshot :refer [try+ throw+]]))

(deftest bad-log-pattern-test
  (let [bad? #(re-find (re-pattern db/bad-log-pattern) %)]
    (doseq [line ["scylla[123]:  [shard 0:main] seastar - Aborting on shard 0, in scheduling group main."
                  "scylla: raft/log.hh:82: raft::log_entry_ptr &raft::log::get_entry(index_t): Assertion `idx >= _first_idx' failed."
                  "raft - committed entries are missing: 7f0e committed to 12 but read only to 9"
                  "init - Startup failed: std::runtime_error (no entry for request id 1b2c)"
                  "Segmentation fault on shard 1."
                  "systemd[1]: scylla-server.service: Main process exited, code=dumped, status=6/ABRT"
                  "systemd[1]: scylla-server.service: Main process exited, code=killed, status=11/SEGV"]]
      (is (bad? line) line))
    ; SCYLLADB-4853 after a SIGKILL is expected; a clean start is fine. A
    ; refused join is the harness starting a node that left, and a SIGKILL
    ; is the harness's kill.
    (doseq [line ["commitlog - segments [/var/lib/scylla/commitlog/CommitLog-2-1.log] could not be read in full"
                  "systemd[1]: scylla-server.service: Main process exited, code=killed, status=9/KILL"
                  "init - Startup failed: std::runtime_error (This node was decommissioned and is not allowed to rejoin the cluster)"
                  "init - Scylla version 2027.1.0 initialization completed."]]
      (is (not (bad? line)) line))))

(deftest log-files-test
  ; Jepsen names a file of a sequence by its path past the directories all
  ; of them share: with both logs under /var/log the journal would be
  ; stored as nX/scylla-jepsen.log, where the :log checker does not look.
  (is (= {"/var/log/scylla-jepsen.log" "scylla-jepsen.log"
          "/tmp/jepsen-repair.log"     "jepsen-repair.log"}
         (jdb/log-files-map (db/db) {} "n1"))))

(defn on-node
  "Calls f on a node that runs nothing. A command line that a pattern in
  results matches gets that result; any other exits 0 with no output. Returns
  what f returned, or the map it threw, and the command lines."
  [results f]
  (let [sent (atom [])
        session (reify cc/Remote
                  (execute! [_ _ {:keys [cmd]}]
                    (swap! sent conj cmd)
                    (merge {:exit 0, :out "", :err ""}
                           (some (fn [[re result]] (when (re-find re cmd) result))
                                 results))))]
    [(c/with-session "n1" session
       (try+ (f) (catch map? e e)))
     @sent]))

(def fifo "/var/lib/scylla.lazyfs/fifo")

(deftest check-lazyfs-test
  ; setup! up to its wait for the previous node, which comes after the check.
  (with-redefs [sdb/wait-for-previous (fn [& _] (throw+ {:type ::checked}))]
    (let [setup (fn [test results]
                  (first (on-node results #(jdb/setup! (db/db) test "n1"))))
          mount (fn [fstype]
                  {#"findmnt .*--target /var/lib/scylla" {:out (str fstype "\n")}})
          no-fifo {(re-pattern (str "test -p " fifo)) {:exit 1}}]
      ; Without --lazyfs a plain data directory is fine.
      (is (= {:type ::checked} (setup {} (mount "overlay"))))
      (is (= {:type ::db/not-lazyfs, :dir "/var/lib/scylla", :fstype "overlay"}
             (setup {:lazyfs true} (mount "overlay"))))
      (is (= {:type ::db/no-lazyfs-fifo, :fifo fifo}
             (setup {:lazyfs true} (merge (mount "fuse.lazyfs") no-fifo))))
      ; A lazyfs mount with its fifo passes.
      (is (= {:type ::checked} (setup {:lazyfs true} (mount "fuse.lazyfs")))))))

(deftest kill-lazyfs-test
  (let [kill (fn [test results] (on-node results #(jdb/kill! (db/db) test "n1")))
        steps (fn [cmds] (map #(re-find #"kill|stop|clear-cache" %) cmds))]
    (is (= ["kill" "stop"] (steps (second (kill {} {})))))
    ; The cache is cleared after the kill and the stop, only through a fifo
    ; and with a time limit.
    (let [[value cmds] (kill {:lazyfs true} {})]
      (is (= ["kill" "stop" "clear-cache"] (steps cmds)))
      (doseq [part ["timeout 5 " (str "test -p " fifo " && ")
                    (str "echo lazyfs::clear-cache > " fifo)]]
        (is (str/includes? (peek cmds) part) part))
      (is (= :clear-cache-sent value)))
    ; No fifo (exit 1), or a write that blocks until timeout's exit 124: the
    ; kill says so and does not throw.
    (is (= [:clear-cache-not-sent 1]
           (first (kill {:lazyfs true} {#"clear-cache" {:exit 1}}))))
    (is (= [:clear-cache-not-sent 124]
           (first (kill {:lazyfs true} {#"clear-cache" {:exit 124}}))))))
