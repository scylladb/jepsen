# Running tests locally

Everything runs in Docker on this machine: one control container (Debian 12, JDK 17, Leiningen)
and five node containers (Debian 12, systemd, Scylla pre-installed, 2 shards, 2 GiB each). The
control container mounts this repository at `/jepsen/scylla` and reaches the nodes over ssh.

The nodes are in three racks: `n1` and `n4` in rack1, `n2` and `n5` in rack2, `n3` in rack3.
Since 2026-11-18 Scylla puts each replica of an SC keyspace in its own rack (SCYLLADB-6372), so
RF 3 needs three racks. A rack must keep one node. Scylla therefore refuses to decommission or
remove `n3`. In rack1 and rack2 it refuses the second node once the first has left.

There is one cluster per machine. The container names are fixed, and the control container
mounts the checkout that created it. Before `env-recreate`, check that nobody else uses the
cluster: `docker ps` and `docker exec jepsen-control pgrep -f 'lein run'`.

Needs Docker with about 16 GB of memory, and on the host `bash`, `ssh-keygen`, `perl` and
`python3`. Tested on macOS with Docker Desktop on arm64 only; on a Linux host expect files in
`store/` owned by root. Run every command from the repository root.

## One test, step by step

At the start of a task, take the newest Scylla first: `bash docker/bin/update-scylla`
([which Scylla is under test](#which-scylla-is-under-test)). Not again until the task ends.

1. Start a fresh cluster. This removes the old cluster and its data. On a machine with no Scylla
   image yet it builds one first, which takes a few minutes.

   ```bash
   bash docker/bin/env-recreate
   ```

   It must print `env: cql up on 5 of 5 nodes` and the Scylla version. Write the version down: a
   bug report needs it.

2. Run the test. This one takes about 6 minutes, so run it in the background.

   ```bash
   docker exec jepsen-control bash -lc 'cd /jepsen/scylla && lein run test --workload sc-register --nemesis partition --time-limit 300 --concurrency 5n --no-install-scylla --node n1 --node n2 --node n3 --node n4 --node n5 --username root --ssh-private-key /root/.ssh/id_rsa'
   ```

   The last lines say `Everything looks good!` (valid), `Analysis invalid!`,
   `Errors occurred during analysis` (`:unknown`) or `Test crashed!`. The exit code of `lein`
   is not the verdict; `results.edn` is.

3. Do the restart check. It restarts Scylla on every node at once, checks that every node serves
   CQL, and saves each node's journal into the run directory.

   ```bash
   bash docker/bin/restart-check
   ```

4. Read the logs: [triage.md](triage.md). Do this for a green run too.

Use a fresh cluster for every test. State leaks between tests: wiped nodes come back with new host
ids, a node can stay banned, and one clock fault leaves the cluster unbootable.

## The same as one command

`docker/bin/run-batch` does steps 1 to 3 for every job and workload. It keeps the Mac awake while
it runs.

```bash
mkdir -p store && JOBS='partition||300' WORKLOADS=sc-register bash docker/bin/run-batch > store/batch.log 2>&1
```

- `JOBS`: one job per line, `nemesis|extra lein args|time-limit seconds`.
- `store/run-batch.last` holds the `lein` output of the test in progress.
- `WORKLOADS`: default is `sc-register`, `sc-wr-register`, `sc-list-append` and
  `sc-batch-isolation`. Name the ported workloads here, with `CONC=10n`.
- `CONC`: `--concurrency`, default `5n`. Set it here, not in the extra args.
- `NODES`: nodes in the cluster, default 5. Use 3 on a machine with less memory than 16 GB.
- `CAP`: seconds a test may run past its time limit before it is killed, default 900.
  Decommissions that time out stretch a run: a 3600 s test took 78 minutes once. Use
  `CAP=1800` for hour-long mixes with topology changes.

The log gets one `== ` line per test with the Scylla version, then the verdict and the
restart-check result. A killed test shows as `TIMEOUT`.

## Workloads

| `--workload` | Tier | Checker | What it checks |
| --- | --- | --- | --- |
| `sc-register` | main | Knossos | single-key reads and writes are linearizable |
| `sc-wr-register` | main | Elle rw-register | transactions of reads, or of writes in one single-partition batch, are strict-serializable |
| `sc-list-append` | main | Elle list-append | no append is lost, and the order of a list never changes |
| `sc-batch-isolation` | main | its own | a batch is applied as a whole |
| `sc-set` | main | `set-full`, linearizable | an added element is in every read that starts after the add was acknowledged; a final read after the faults heal finds lost adds |
| `sc-causal-reverse` | extra | its own | a read never shows a write without a write that completed before it began |
| `sc-sequential` | extra | its own | a writer writes 5 keys in order and a reader reads them in reverse; a later key without an earlier one fails. The only workload whose operations span partitions, so tablets and Raft groups |
| `sc-long-fork` | extra | its own | no two reads see two inserts in opposite orders |
| `sc-multi-key-acid` | extra | Knossos | batches of several rows of one partition, and `IN` reads of them, are linearizable |

The last five are ported from other Jepsen suites; README.md names the donors and what was not
ported, and why. `sc-set` and `sc-multi-key-acid` put 2 clients per node on a key, the others 5
clients, and `--concurrency` must be a multiple of both: use `10n` for these two and for
`test-all-sc`. With `5n` they crash at the start. `sc-sequential` needs 2 clients or more, a
writer and a reader, and refuses to start with 1.

`test-all-sc` runs the main tier. The extra tier runs only when named with `--workload`, never
in a hunt round: these four add coverage more than power to find a bug. `sc-sequential`'s order
follows from linearizable keys, `sc-long-fork` checks less than Knossos does in
`sc-multi-key-acid` on the same kind of partition, `sc-causal-reverse` nearly repeats `sc-set`,
and `sc-multi-key-acid` adds to `sc-wr-register` mostly its final read.

`sc-register`, `sc-list-append`, `sc-set` and `sc-multi-key-acid` read every key again after the
faults heal, each key until a read succeeds, for a minute at most. In `sc-list-append` a key is
a partition, and its read names every list the partition's transactions named. A key with no
such read has `:final-read? false` and is `:unknown` (in `sc-set` only if an add was invoked on
it); a run with an `:unknown` key is no pass.

The main tier in a row: `lein run test-all-sc --nemesis partition --concurrency 10n ...` in
place of `lein run test --workload ...`. Always pass `--nemesis`. Without it `test-all-sc` runs six fault
sets, clock and membership among them.

The EC workloads run the same way: `--workload cas-register`, `counter`, `cmap`, `cset`,
`write-isolation`, `list-append`, `wr-register`, `mv`, `batch-set` or `batch-return`, or all of
the first seven with `lein run test-all --nemesis ...`. `cas-register` needs `--concurrency 10n`.
`mv` is expected to be invalid.

## Faults

`--nemesis` takes a comma-separated list.

| Fault | What it does | Known to trigger (see [triage.md](triage.md)) |
| --- | --- | --- |
| `pause` | SIGSTOP and SIGCONT of Scylla | |
| `partition` | iptables drops between node groups | |
| `kill` | SIGKILL, then start | |
| `restart` | graceful `systemctl restart` of one node, a minority, a majority or all | slow stops: 6327, 6334 |
| `clock` | steps and skews the wall clock | 6011: every node fails to start |
| `decommission`, `remove`, `repair` | topology changes; `membership` means all three. `repair` starts `nodetool repair` and `nodetool cluster repair` in the background and does not wait | 4753; 5657 on builds without its fix |
| `rf` | `ALTER KEYSPACE`: adds or removes one rack of the SC keyspace, between 2 and 4 racks, so between 2 and 3 here. Does nothing with `--no-sc` or with a workload that is not `sc-*` | 4753; 5657 on builds without its fix |
| `schema` | adds and drops a column, alters the table, cycles a decoy table. Only with an `sc-*` workload | 5027, together with `partition` and `restart` |
| `packet` | `tc netem` on the nodes' network: delay, loss, corruption, duplication, reordering or a rate limit, one at a time | |
| `none` | no faults | |

- `--partition-targets one,minority-third` or `majorities-ring`. The default is `majority`.
- `--nemesis-interval SECONDS`: pause between faults, default 10. The first fault comes 5 s
  after the clients begin, so a run of 5 s or less has none.
- `--kill-targets majority,all`: the node sets `kill` picks from, of `one`, `minority-third`,
  `minority`, `majority` and `all`. Default: any of them.
- A kill shows that acknowledged writes survive only if such writes come before it and
  successful reads of the same keys come after it. On a 3-node cluster on one host a start of
  two or three nodes takes 1.5 to 3 minutes, and a start of one node under `--rate 1000` 4 to
  5, so the next kill comes the moment the start returns. After a kill of all nodes nothing
  is served before the next kill; after a kill of a majority, for a minute at most. So choose
  the targets by what the workload reads:
  - `sc-set`, `sc-multi-key-acid`: `--kill-targets majority,all`. Their final reads come after
    the last kill, and the first kill comes after 5 s of acknowledged writes.
  - `sc-causal-reverse`: `--kill-targets majority`. A key ends after 500 operations, failed
    ones too, so only some keys outlive an outage and are read after it: 3 of 10 and 6 of 20 in
    one run.
  - `sc-sequential`, `sc-long-fork`: `--kill-targets one`, which leaves a quorum serving. They
    read only the newest keys, and after an outage those are the keys of failed writes. So
    they check the writes in flight when a node dies, not that an acknowledged write survives.
- `--lazyfs`: `kill` also drops every write the node did not fsync, as a power loss would. Needs
  a cluster started with `JEPSEN_LAZYFS=1 bash docker/bin/env-recreate`, and setup fails without
  it. Run it with `--kill-targets majority,all --nemesis-interval 60`: a write is lost only when
  most of its replicas lose it, and all lazyfs nodes start in 10 to 60 s. README.md says what
  lazyfs changes on the nodes, and its canary. In the history the value of each `kill` is
  `:clear-cache-sent` per node, or `[:clear-cache-not-sent EXIT]` where lazyfs did not take the
  command: a run with one of those did not test what it was run for. Every kill of Scylla by the
  harness drops the writes: the `kill` fault, a kill by the membership fault, and Jepsen's own
  kill at the end of the test, which only the restart check sees.
- A node that does not come back from a `restart` (`:start-failed`, `:not-up`) is left down on
  purpose, as it failed, for the triage. With `restart` alone nothing starts it again before the
  end of the test; the restart check does.
- `--leave-db-running`: Jepsen does not SIGKILL Scylla at the end of the test. The restart check
  then tests a graceful stop. Without the flag it tests a start after SIGKILL.

[hunt.md](hunt.md) lists which mixes ran clean and which hit a known blocker. Check in Jira
whether a blocker is fixed in your build before you spend hours on such a mix.

## Load

Defaults are light: `--rate 10` is about 10 requests per second in total, and a 300 s test does
about 3,000 operations.

| Used in | Flags |
| --- | --- |
| long runs with `pause`, `partition`, `kill` | `--key-count 10 --max-writes-per-key 64 --rate 500 --concurrency 20n`, 1800 to 3600 s |
| runs with topology, `restart`, `rf`, `schema` | `--leave-db-running --max-writes-per-key 64 --rate 200`, 3600 s |
| high contention | `--concurrency 20n --key-count 3 --max-writes-per-key 128 --rate 50` |

The five ported workloads are run with `--rate 1000`: a client waits for its operation, so the
cluster sets the pace. On a 3-node cluster on one host, with `--concurrency 10n` and no faults,
that is 25 (`sc-sequential`) to 92 (`sc-long-fork`) successful operations per second and at most
7 timed-out operations in a minute. At the default rate they test little: in `sc-set` one node
then coordinates 91% of the requests, and 41 of 569 successful reads overlap an add to their
set. At `--rate 1000` the three nodes take 36, 33 and 30%, and 967 of 976 reads overlap an add.
`sc-set` also keeps its donor's four paces, one per key in turn: an operation every 0.1, 1, 10
or 100 ms on average, so for some of its keys `--rate` is not what limits the pace.

`--key-count` and `--max-writes-per-key` shape only the two Elle workloads, `sc-wr-register` and
`sc-list-append`. `sc-register` ignores them: it always runs 5 clients per key and 100 to 200
operations per key.

## The canary

A canary is a run that must fail. It proves the checker can fail. The same workload runs on an
eventually consistent keyspace with consistency ONE under a partition, where stale reads are
certain:

```bash
docker exec jepsen-control bash -lc 'cd /jepsen/scylla && lein run test --workload sc-register --no-sc --nemesis partition --read-consistency one --write-consistency one --time-limit 120 --concurrency 5n --no-install-scylla --node n1 --node n2 --node n3 --node n4 --node n5 --username root --ssh-private-key /root/.ssh/id_rsa'
```

Expected: `:valid? false`. Consistency levels are lower case. `sc-batch-isolation` has no failing
canary: a single-partition batch is one mutation on an eventually consistent table too.

## Where the results are

Each run writes `store/<test name>/<timestamp>/`. The test name contains spaces, so quote the
path. `store/latest` points at the last run.

| File | Content |
| --- | --- |
| `results.edn` | the verdict: top-level `:valid?` is `true`, `false` or `:unknown` |
| `history.txt`, `history.edn` | every client operation and every fault |
| `jepsen.log` | the harness log; read it when there is no `results.edn` |
| `nX/scylla-jepsen.log` | the node's journal from the end of setup to the end of the test. The `:log` checker in `results.edn` fails the run when it shows an abort, an assertion, a segfault, `committed entries are missing` or `Startup failed`, except a refused rejoin of a node that left |
| `nX.journal` | the node's journal after the restart check. It has no log levels |
| `nX.err` | the journal lines of priority error and above |
| `nX-raft.tgz` | commitlog and `system.raft_groups` of a node that did not start |

`lein run analyze`, with no options, checks the newest saved history again, for example after a
checker fix.

`docker/bin/key-ops [RUN_DIR]` counts, for a workload with one generator per key, the keys that
got an ok operation of each kind, and an ok final read. A valid run whose keys mostly lack a
kind proved little.

`store/` is in `.gitignore`. Never commit it. Evidence for a bug report is copied out of it: the
journal lines, the history excerpt, the `nX-raft.tgz`.

## Tear down

```bash
docker compose -p jepsen down -v
```

## Which Scylla is under test

The newest master build, unless the user names another one. The version must not change in the
middle of a piece of work.

- `docker/bin/update-scylla` is the only command that changes the version. It builds the node
  base image `jepsen-scylla:current` from the apt list file named in `settings.env`
  (`SCYLLA_LIST`, by default the newest master). It prints the old and the new version and takes
  a few minutes.
- Run it **at the start** of a task or a hunt. Never in the middle of a hunt, and never between a
  failing run and its triage.
- `env-recreate` and `run-batch` never change the version. `env-recreate` prints it, with the
  date the image was built.
- If the user names another build, put its list file into `SCYLLA_LIST` and run `update-scylla`.
- A new build changes which known bugs apply. Check their status in Jira, and the fix dates in
  [triage.md](triage.md).

## Traps

- **All containers share one clock.** The `clock` fault steps every node at once. On a real
  cluster each node has its own clock; this setup cannot test that.
- **A sleeping host looks like a clock fault.** Sleep freezes the Docker VM, and on wake the clock
  of every container jumps. Scylla then fails as in SCYLLADB-6011. `run-batch` holds the Mac awake;
  for a manual run use `caffeinate -i -w <pid>`. If a run crossed a sleep, triage it as a clock run.
- **Jepsen SIGKILLs Scylla at the end of every test** unless `--leave-db-running` is given. After a
  SIGKILL a node can refuse to start (SCYLLADB-4853). The nodes therefore run with
  `strongly_consistent_tables_start_on_damaged_commitlog: true`. This workaround may drop
  committed entries.
- **`fs.aio-max-nr`** is a setting of the Docker VM and is lost when Docker restarts.
  `env-recreate` sets it. Without it Scylla does not start.
- **A Docker restart kills the run.** Rerun the test; do not analyse the partial result.
- **The journal can rotate** in an hour-long run with heavy log spam. If a node's journal starts
  after the event you look for, say so; do not guess.
- **`status=127` on a node** is not a crash. The membership fault hides the Scylla binary of a node
  it wiped, so that nothing restarts it.
- **The first `lein run` on a machine** downloads the dependencies into `docker/.m2`. That takes from a
  minute to many minutes, and each checkout has its own `docker/.m2`. If the download fails, `lein` ends at once with `Failed to read artifact descriptor`
  and no test runs: run it again.

## What was changed in the Docker setup

`docker/` is `jepsen-io/jepsen` at commit `50de29bb`, directory `docker/`, with these changes:

| Change | Where | Why |
| --- | --- | --- |
| JDK 17 from apt | `control/Dockerfile` | arm64 hosts. Jepsen 0.3.10 is the newest release that runs on JDK 17 |
| This repository is mounted, not copied | `template/docker-compose.yml.tpl` | upstream expects the Jepsen monorepo as the parent directory |
| Scylla pre-installed, developer mode, service disabled | `node/Dockerfile.scylla` | the tests run with `--no-install-scylla`: Jepsen starts, stops and kills Scylla and never installs or configures it |
| The node image is built in two steps: a base with Scylla, then the boot scripts | `node/Dockerfile.scylla`, `node/Dockerfile` | a rebuild of the scripts cannot pull a newer Scylla |
| `scylla.yaml` written at boot: addresses, seed `n1`, the rack, the SC feature flag, the 4853 workaround, `--smp 2`, 2 GiB | `node/configure-scylla.sh` | Jepsen no longer configures the nodes |
| `/usr/sbin/tcpdump` symlink | `node/Dockerfile.scylla` | Jepsen hard-codes that path |
| ed25519 key | `bin/up` | Debian 12 sshd rejects the RSA SHA-1 signature of Jepsen's ssh library |
