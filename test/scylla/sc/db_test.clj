(ns scylla.sc.db-test
  (:require [clojure.test :refer [deftest is]]
            [jepsen.db :as jdb]
            [scylla.sc.db :as db]))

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
