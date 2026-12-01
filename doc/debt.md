# Known debt

A list for future agents. None of it is in progress. Do not start an item without the user's word.
Items that are bugs of the harness have a Jira issue under the epic named in `settings.env`.
Nothing here is a reason to delete tests: both the SC and the EC tests are kept.

## Code

- **The EC workloads do not run on the local cluster** (SCYLLADB-6820). `cas-register`, `counter`, `cmap`,
  `cset`, `write-isolation`, `list-append`, `wr-register`, and `mv`, `batch-set`, `batch-return`
  outside `test-all`. They are to be kept and made to run. Measured on 2026-12-01 with
  `lein run test-all --nemesis none --time-limit 30 --no-install-scylla`: 7 of 7 crash in setup.
  They create their keyspace with `SimpleStrategy`, and Scylla refuses that because tablets are on
  by default: `SimpleStrategy doesn't support tablet replication`. By hand, the same statement
  with `AND tablets = {'enabled': false}` is accepted. Nine files create the keyspace this way.
  What fails after that is unknown: they were last run before the move to Jepsen 0.3.10.
- **`--install-scylla` is still the default.** Every SC run must pass `--no-install-scylla`.
  Without it Jepsen reinstalls Scylla and overwrites `scylla.yaml`, which removes the SC feature
  flag.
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
  the coordinator did not start the write. Never disproved, never proved.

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
- **The `rf` fault does nothing on builds since 2026-11-18** (SCYLLADB-6821). SC keyspaces now store a rack list,
  not a number (SCYLLADB-6372). The fault parses the replication value as a number and sends
  numeric `ALTER KEYSPACE` statements, which Scylla refuses for a rack-list keyspace. It needs a
  rewrite to rack lists. Known from the code of the fault and of Scylla; not run.
- **The topology faults do not know about racks.** They pick any node; Scylla refuses the last
  node of a rack. Expect refused decommissions that the fault records as failures.
- **On older builds the `rf` fault stopped being useful after its first stuck change**:
  SCYLLADB-4753 refused every later `ALTER KEYSPACE` for the rest of the run.
- **`repair` may be a no-op on new builds.** Since late November 2026 Scylla refuses repair of SC
  tables (commits 811dd64518, 9d0cd5c32c). Not checked what the `repair` fault does now.

## Environment

- **An older Scylla build was never installed through `SCYLLA_LIST`.** The setting takes any apt
  list file; only the newest master was tried.
- **One clock for all containers.** Clock skew between nodes cannot be tested here.
- **The automatic check for SCYLLADB-5657 was not brought over.** `check5657.py` replayed a
  node's saved commitlog and said "known 5657" or "unexplained". It depended on four more scripts
  written during triage. With 5657 fixed it has little value; the manual signature is in
  [triage.md](triage.md).
- **Old run data**: about 60 GB under `store/` in the checkouts used in November 2026
  (`~/src/scylladb-jepsen`, `-exp`, `-exp2`, `-exp3`). Nothing reads it.

## Not covered by any run so far

Disk faults on the commitlog, more than one datacenter, comparing replicas after a run, runs
longer than an hour per workload, and `kill` together with topology changes and `clock` (blocked
by SCYLLADB-6011 and SCYLLADB-4753).
