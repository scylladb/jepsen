# Triage of a run

Read the logs of every run, green or red. Then decide: harness, checker, known Scylla bug, or new
Scylla bug. Work through this page in order. Do not call anything new before the known-bug table
is applied.

## 1. What to read

All paths are inside the run directory, `store/<test name>/<timestamp>/`.

1. **The verdict.** The top-level `:valid?` is the last `:valid?` in `results.edn`:
   `grep -a ':valid?' results.edn | tail -1`. No `results.edn` means the run crashed or hung: read
   the end of `jepsen.log`.
2. **The operation counts**, under `:stats` in `results.edn`: ok, fail, info. A green run where
   most operations failed proves nothing.
3. **The faults**: `grep -a ':nemesis' history.txt`. Check that the faults you asked for really
   happened and what each returned.
4. **Every node's journal**, `nX.journal`. First the counts:

   ```bash
   for n in n1 n2 n3 n4 n5; do echo "$n: crash=$(grep -acE 'Aborting on shard|Segmentation|code=dumped' $n.journal) startfail=$(grep -ac 'Startup failed' $n.journal) missing=$(grep -ac 'committed entries are missing' $n.journal) snapshot=$(grep -ac 'transfer_snapshot() not implemented' $n.journal) sigkill=$(grep -ac 'status=9/KILL' $n.journal)"; done
   ```

   The saved journal has no log levels. The lines of priority error and above are in `nX.err`:
   read all of them.

   Then read around every hit. Also read:
   - each start: from `Scylla version` to `init - serving`, or to `Startup failed`;
   - each stop: the time from `Stop transport: shutdown rpc and cql server done` to
     `Announcing shutdown` and to `shutdown complete`. A graceful stop takes a few seconds. A
     longer one needs an explanation;
   - the lines right before and after each fault time from the history.
5. **The restart check** output: which nodes did not serve CQL, and the `Startup failed` line.

A crash, a failed start, a hung stop or an unexplained error line in a green run is a finding.
Triage it.

## 2. Harness or Scylla

It is the **harness** when:

- the symptom follows something no operator would do: wiping a live member, restarting a
  decommissioned node, killing a node the harness itself had hidden;
- the run hung with no fault active and the nodes are healthy. Look at the control container:
  a stuck ssh command, a worker that died;
- `:exceptions` in `results.edn` has `:valid? false`: the client did not map a driver exception;
- an anomaly depends on a write the client recorded as failed (see the client facts below);
- the nemesis recorded a wrong outcome: a crash read as a clean restart, a timeout read as done.

It is the **checker** when section 4 applies.

It is **Scylla** when a node crashed, failed to start, hung in a stop, or gave a wrong answer, and
a harness cause is ruled out. Then, in this order:

1. Match it against the known-bug table.
2. If nothing matches, it is a new Scylla bug candidate. The lead goes on with
   [reproducer.md](reproducer.md), while the cluster is still up.

Facts about the client and the environment to weigh first:

- After any SIGKILL a lost committed entry may be SCYLLADB-4853, not a new bug: the nodes run
  with its workaround ([running.md](running.md#traps)).
- The client records a write as failed (`:fail`) on `UnavailableException` and
  `NoHostAvailableException`, on the assumption that such a write was never started. If an
  anomaly involves the value of such a write, the assumption was wrong for it: a harness bug.
  Change the mapping to `:info`.
- A failed read is always `:fail` and is never evidence of anything.
- The keyspaces of the workloads, `jepsen_sc` and `jepsen_keyspace`, are dropped before each run.
  Rows cannot leak between runs.
- The saved journal covers the whole life of the container, not only this run's restart. Check the
  timestamp of a line before you use it.
- A run that crossed a host sleep or followed a `clock` fault is a clock run: use the 6011 row.

Harness bugs that already happened, as examples of what they look like:

| Symptom | Cause |
| --- | --- |
| a run sat for 10 hours | `pgrep -f` matched its own pipeline and stopped it with SIGSTOP |
| every later join was cancelled, "required nodes are dead" | the membership fault wiped a node while its decommission was still running |
| two clusters in one test, `bootstrapping group 0 from scratch` twice | a wiped `n1` was its own seed |
| many `not-up` results of the `restart` fault | the harness waited 120 s, Scylla's shutdown bound is 300 s |
| Elle `:unknown` under kill | a client with no host burned all its operations in milliseconds |
| `Startup failed: This node was decommissioned` | the harness restarted a node that had left |

## 3. Known Scylla bugs

Signatures are `scylla-server` journal lines. "Status" is the Jira status on 2026-12-01. The
table was built on builds `2027.1.0~dev-0.20261102` and `0.20261104`.

A fixed issue still fires on a build older than its fix. The version string carries the build
date: compare it with the date of the fix.

| Fixed | By commit in scylladb/scylladb | Merged |
| --- | --- | --- |
| SCYLLADB-5657 | 9a5b7e6df4 | 2026-11-29 |
| SCYLLADB-6327 | c0cb7dc1d7 | 2026-11-18 |
| SCYLLADB-5079 | c8f2080a8e | 2026-11-11 |
| SCYLLADB-4756, SCYLLADB-4671 | b78f9ab86c | 2026-11-19 |
| SCYLLADB-4854: Scylla now refuses repair of SC tables | 9a293ab202 | 2026-11-27 |
| the two stop stalls without an issue | 912fbb672f, 09bc661bd0 | 2026-11-09 |
| SCYLLADB-6066 | d560c20266 | 2026-11-16 |

Build `0.20261130.188d4d5ebdb9` has all of them.

| Signature | Issue | Status |
| --- | --- | --- |
| `committed entries are missing: <group> committed to N but read only to M` after a clock step, a host sleep or a VM time sync. Often with an abort at `raft/log.hh:82` on the first start after the step | SCYLLADB-6011 | New |
| The same line with no clock step. Earlier in the same process: `erase_persisted_state` for the group on shard S, then `starting raft server for tablet` for it on the same shard. The stop can be a kill or a clean shutdown | SCYLLADB-5657 | Done |
| `transfer_snapshot() not implemented`, thousands of times; `streaming ... failed: rpc call timed out` every 5 min; a tablet stuck in `write_both_read_old` or `write_both_read_new`; `tablet draining failed ... due to streaming failed`; decommission or removenode hangs | SCYLLADB-4753, root cause SCYLLADB-2565 | New |
| `ALTER KEYSPACE` times out after 330 s, then every later one is refused with `Another RF change for this keyspace jepsen_sc ongoing` | SCYLLADB-4753 | New |
| `no request can proceed. Dead nodes: {...}` repeated; joins or decommissions queued and never answered during a tablet migration | SCYLLADB-3841; SCYLLADB-5079 when the cancel of a drain failure is dropped | New; Merged |
| `Startup failed: ... no entry for request id <uuid>` on every start of a node killed while joining | SCYLLADB-6087 | New |
| A joining or leaving node waits forever although the coordinator reported completion; `system.topology_requests` shows `done=False`. Needs a clock step back or skew | SCYLLADB-6088 | New |
| `wait_for_ip failed ... failed to obtain an IP for <dead joiner> in 30s` rejects a live joiner | SCYLLADB-6089 | New |
| `received request to join from host_id` for a host id that already left, and the request is placed | SCYLLADB-6066 | Done |
| Client gets SERVER_ERROR `unknown verb` right after a restart | SCYLLADB-4722 | In Review |
| `Not all Raft groups started: timedout`, CQL closed for 30 s after several nodes restart together | SCYLLADB-6019 | New |
| `segments [...] could not be read in full` after a SIGKILL, and the node still starts | SCYLLADB-4853, expected with the workaround | In Review |
| Client errors "at consistency ONE" on an SC table | SCYLLADB-4756, SCYLLADB-4671 | Done |
| `unexpected transition stage repair` | SCYLLADB-4854 | Done |
| `Startup failed` with `raft_replay_error: failed to replay raft batch for group ... couldn't find schema for table ... and mutation schema version ...`, on every start. A schema change did not reach the node before it stopped | SCYLLADB-5027; fix in scylladb/scylladb#32912 (SCYLLADB-6021) | In Review |
| A stop is silent between `Sending a GossipShutdown to <peer>` and `Disable and wait for gossip loop started`: about 2 min when the peer restarted behind a partition, up to 7 min when the stop came within 20 s of a partition | SCYLLADB-6327 | Done |
| A stop is silent between `Stop transport: shutdown rpc and cql server done` and `Announcing shutdown`, 11 to 16 min, and ends in the second of `client connection dropped: recv: Connection timed out`. The node had started during a partition and never logged the other side UP or DOWN | SCYLLADB-6334 | New |
| A stop logs `Shutting down native transport server`, then `Timed out waiting for connections shutdown` 30 s later, then nothing until systemd sends SIGKILL at 900 s. The node was coordinating a DDL statement that its client had given up on | no issue; fixed upstream by commit 912fbb672f | fixed |
| A stop takes 74 to 300 s after `Shutting down strongly consistent groups manager`, behind a migration stuck on 4753 | no issue; fixed upstream by commit 09bc661bd0 | fixed |

Triggers already reported in Jira. A new trigger for a known bug is worth one new comment; a
repeat of these is not.

| Issue | Reported triggers |
| --- | --- |
| SCYLLADB-5657 | load-balancer move away and back, membership changes, kill, graceful restart, RF 3 to 2 to 3 |
| SCYLLADB-4753 | paused node, restarted leader, new replica under heavy writes, one hot tablet (`sc-batch-isolation` writes one partition), RF change in either direction, RF 3 to 2 left in `write_both_read_new` |
| SCYLLADB-6011 | clock fault, host sleep |
| SCYLLADB-5027 | `schema` with `partition` and a graceful restart, no crash needed |
| SCYLLADB-6327 | peer restarted behind a partition; stop shortly after a partition began |

Expected lines, not bugs:

- `raft operation [read_barrier] timed out, there is no raft quorum`: a DDL statement or a join
  went through the minority side of a partition.
- Decommission refused with `Node in STARTING state` or `Operation decommission is in progress`.
- `allocate_replica ... ran out of candidates`: RF 4 with fewer live nodes. Refused, although it
  is logged as a server error with a backtrace.
- `Replication factor N exceeds the number of racks`, `only rack list is allowed`: SC keyspaces
  use rack lists since 2026-11-18. The cluster has three racks ([running.md](running.md)).
- A refused decommission or removenode of the last node in a rack: same change.
- `Startup interrupted`: a stop arrived during a start.
- `banned from the cluster`, `This node was decommissioned`: the node left and was started again.
- Long unavailability under `kill` or `restart`: each restart of several nodes costs 30 s (6019).

## 4. Checker false alarms and limits

| Result | Meaning | Do |
| --- | --- | --- |
| Elle `:cyclic-versions` from `sc-wr-register` | Elle 0.2.5 had a bug that reports false version cycles. `scylla.sc.elle-patch` fixes the known case. Elle 0.2.8 still warns about false cycles with `:linearizable-keys?` | Check the history again with Elle 0.2.8 before you blame Scylla. It needs JDK 21: use a `clojure:temurin-21-lein` container. There is no script for it here ([debt.md](debt.md)) |
| Elle `:empty-transaction-graph` | the key or partition had no successful operation. Such a key is called vacuous | nothing: the harness marks it `:vacuous? true` and it does not fail the run |
| top-level `:valid? :unknown` with no ok operation | the cluster was down for the whole test | harness or environment, not a pass |
| `:log` `:unknown` with `:missing [nodes]` | the journal of those nodes was not exported or not downloaded, so they were not checked for crashes | `jepsen.log` has no `downloading /var/log/scylla-jepsen.log` line for them. If the restart check ran, `nX.journal` holds their whole journal: read the span of this test |
| a key `:unknown` with `:final-read? false`, from `sc-register`, `sc-list-append`, `sc-set` or `sc-multi-key-acid` | no read of the key succeeded in the minute after the faults healed, so its last acknowledged writes were never looked for | find out why the healed cluster did not serve the read: the journals, and the errors of the `:final?` reads in the history |
| Knossos `:unknown` with `:cause :out-of-memory`, from `sc-register` | checker limit: too many unknown-outcome operations on a key. Typical when whole-cluster restarts fail tens of thousands of operations. No flag helps: `sc-register` ignores `--max-writes-per-key` | nothing. The run proved nothing about linearizability; the node logs still count |
| `sc-batch-isolation` canary is valid | by design, see [running.md](running.md#the-canary) | nothing |

`:unknown` is never a pass. A valid run with many vacuous keys is a weak pass: `hunt-rows` prints
the count.

## 5. The triage note

One note per run, short:

- the run directory, the fault mix, the Scylla version;
- the verdict in bold: **harness**, **checker**, **known SCYLLADB-N**, **known SCYLLADB-N, new
  trigger**, or **new Scylla bug candidate**;
- the evidence: file, line number, the journal line, the time. A timeline when order matters;
- what was ruled out and how;
- the next step.

The lead spot-checks at least one cited line against the journal before it records the verdict.
An agent that was handed a hypothesis tends to confirm it.
