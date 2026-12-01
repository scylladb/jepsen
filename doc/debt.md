# Known debt

A list for future agents. None of it is in progress. Do not start an item without the user's word.
Items that are bugs of the harness have a Jira issue under the epic named in `settings.env`.
Nothing here is a reason to delete tests: both the SC and the EC tests are kept.

## Code

- **The EC workloads are only smoke-tested.** On 2026-12-01 each ran once for 30 s without
  faults: `cas-register`, `counter`, `cmap`, `cset`, `write-isolation`, `list-append`,
  `wr-register`, `batch-set`, `batch-return` valid, and `mv` invalid, which its own comment
  expects. They have never run with faults on this cluster, and their client, `client.clj`, was
  not reviewed against the client rules of [harness.md](harness.md). Their keyspace uses
  `SimpleStrategy` on vnodes; a variant on tablets was not tried.
- **`--install-scylla` is still the default** for `test` and `test-all`, with `--version 4.2`.
  A single SC run must pass `--no-install-scylla`, or Jepsen reinstalls Scylla and overwrites
  `scylla.yaml`, which removes the SC feature flag. `test-all-sc` sets it itself. The install
  path has not been run since the move to Jepsen 0.3.10.
- **Run names contain `lwt`** (`sc-register lwt partition`) because `--lwt` defaults to true. SC
  has no LWT. The store paths and `hunt-rows` depend on the name.
- **Java driver 3.x.** `com.scylladb/scylla-driver-core 3.7.1-scylla-2` through alia 4.3.3. The
  3.x line reaches end of life, planned for Q2 2027. alia 5.0.0 runs on driver 4.x, and
  `com.scylladb:java-driver-core-shaded` 4.19.4.0 exists. In the SC workloads only
  `src/scylla/sc/client.clj` touches the driver: the retry policy, the exception classes, the
  timestamp generator, the whitelist load balancing, the idempotence flag. Shared code touches it
  in three small places: `core.clj` (the `ConsistencyLevel` enum and logger names), `nemesis.clj`
  (one exception class) and `db.clj`. A migration must keep every client rule in
  [harness.md](harness.md); `test/scylla/sc/client_test.clj` pins them. The 3.x driver is not
  tablet-aware, so each SC write takes a forwarding hop: slower, not unsound.
- **Jepsen 0.3.10, Elle 0.2.5, JDK 17.** Newer Jepsen and Elle ship JDK 21 classes and Debian 12
  has no JDK 21 package. The Elle false-alarm fix is therefore a local patch,
  `scylla.sc.elle-patch`. Moving the control image to JDK 21 removes the patch.
- **The membership fault is the most fragile code**: about 30 fix commits, most of
  `nemesis.clj` and parts of the old `db.clj` (wipe, `nodetool status` parser). Its unit tests
  cover only the choice of the next step.
- **The client records a write as failed on `Unavailable` and `NoHostAvailable`.** This assumes
  the coordinator did not start the write. Never disproved, never proved. Until it is,
  [triage.md](triage.md) says how to treat an anomaly that depends on such a write.

## Findings of the code review of 2026-12-01, not fixed

An independent review of the whole harness read the code; nothing below was reproduced in a run.
Confirm each with a run or a unit test before fixing it. Each has a Jira issue under the epic of
`settings.env`.

- SCYLLADB-6823. `sc/db.clj` `setup!`: a refused join anywhere in the last 500 journal lines makes it wipe the
  node, also when the start failed for another reason. It should match only the `Startup failed`
  line written after its own start.
- SCYLLADB-6824. `core.clj`, final phase: the log, the 10 s sleep and the final reads are one vector in one
  phase, so the final reads of the workloads that have them do not wait for recovery.
- SCYLLADB-6825. `sc/db.clj` `start!` blocks, and it runs on the only nemesis thread for the `kill` and
  `add-node` operations. A node that cannot finish its start under a partition blocks the thread
  that would heal the partition.
- SCYLLADB-6826. `core.clj` `all-tests`: the standard fault sets are not expanded, so `test-all` and
  `test-all-sc` without `--nemesis` run `membership` as a fault that only passes. `restart`,
  `rf` and `schema` are in no standard set.
- SCYLLADB-6827. `nemesis.clj`, decommission: results such as `:remove-in-progress` or `:repair-failed` stay
  pending, and the wipe operation can then wipe a live member.
- SCYLLADB-6828. `sc/db.clj` `setup!`: a node the previous test left wiped and disabled is started with seed
  `n1`; if it is `n1`, it starts a cluster of its own.
- SCYLLADB-6829. `sc/client.clj`: `ReadFailureException` is treated as definite, so a write answered with it
  becomes `:fail`.
- SCYLLADB-6830. `sc/wr_register.clj` `some-ok`: any successful operation counts. A run where every write was
  rejected and every read returned nothing ends valid.
- SCYLLADB-6831. `nemesis.clj` `heal-all!` heals, resumes and starts nodes without a record in the history.
- SCYLLADB-6832. `sc/client.clj` `await-open` does not close the cluster object when its probe query throws.
- SCYLLADB-6833. Docstrings that contradict the code: the header of `sc/client.clj` ("`:fail` only for reads"),
  `journal-since-mark` in `db.clj`. Three comments point at a plan file that is not in this
  repository.
- SCYLLADB-6833. Unit tests pin the timed-out-write rule only for `ServerError`, and nothing covers the result
  handling of the topology operations.

## Checks

- **The restart check only asks whether nodes start.** It does not read acknowledged data back
  after the restart.
- **`sc-register` often ends `:unknown`** in mixes with whole-cluster restarts: Knossos runs out
  of memory on the unknown-outcome operations. Those runs check node health only. The workload
  has no knob for it: it ignores `--key-count` and `--max-writes-per-key`.
- **No script to re-check a history with Elle 0.2.8.** The one used in November was lost with its
  temp directory.
- **The help text of `--rate` is wrong.** It says "per thread"; the rate is the total.
- **`sc-batch-isolation` has no failing canary.**
- **The `rf` fault cannot reach RF 4 here**: it adds or removes one rack, and the cluster has
  three. It may remove a rack with live nodes and keep one whose only node is down. With
  `--no-sc` the keyspace has no rack list and the fault does nothing.
- **The topology faults do not know about racks.** They pick any node; Scylla refuses the last
  node of a rack. Expect refused decommissions that the fault records as failures.
- **The `rf` fault stops being useful after its first stuck change**: SCYLLADB-4753 then refuses
  every later `ALTER KEYSPACE` for the rest of the run.
- **`repair` does nothing for the SC keyspace on new builds.** Since late November 2026 Scylla
  does not repair SC tables (merge 9a293ab202): in a run on 2026-12-01 the repair log had no line
  for `jepsen_sc`. The fault still repairs the EC workloads' keyspace. It only starts the repair:
  nothing checks how it ended, the output is in `nX/tmp/jepsen-repair.log`.

## Environment

- **No CI** (SCYLLADB-6837). Nothing runs the unit tests on a pull request; the pre-commit hook
  is the only guard.

- **An older Scylla build was never installed through `SCYLLA_LIST`.** The setting takes any apt
  list file; only the newest master was tried.
- **One clock for all containers.** Clock skew between nodes cannot be tested here.
- **The automatic check for SCYLLADB-5657 was not brought over.** `check5657.py` replayed a
  node's saved commitlog and said "known 5657" or "unexplained". It depended on four more scripts
  written during triage. With 5657 fixed it has little value; the manual signature is in
  [triage.md](triage.md).

## Not covered by any run so far

Disk faults on the commitlog, more than one datacenter, comparing replicas after a run, runs
longer than an hour per workload, and `kill` together with topology changes and `clock` (blocked
by SCYLLADB-6011 and SCYLLADB-4753).
