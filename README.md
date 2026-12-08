# Scylla

This repository implements Jepsen tests for Scylla.

There are two sets: the Strong Consistency (SC) workloads for tables with
`consistency = 'global'`, and the older workloads for eventually consistent tables. Both run
against a local 5-node Docker cluster. AI agents develop and run the repository; their
instructions are in [CLAUDE.md](CLAUDE.md) and [doc/](doc/).

## Running locally

Needs Docker with about 16 GB of memory. The control node and the Scylla nodes are containers
built from `docker/`.

```
bash docker/bin/env-recreate
docker exec jepsen-control bash -lc 'cd /jepsen/scylla && lein run test --workload sc-register --nemesis partition --time-limit 300 --concurrency 5n --no-install-scylla --node n1 --node n2 --node n3 --node n4 --node n5 --username root --ssh-private-key /root/.ssh/id_rsa'
bash docker/bin/restart-check
```

The first command starts a fresh cluster (and builds the Scylla image if there is none), the
second runs one test, the third restarts every node and saves the node logs. Results are in `store/latest`. The full guide, with the faults, the load
used in long runs and the traps, is [doc/running.md](doc/running.md). How to read a result is
[doc/triage.md](doc/triage.md).

## Strong Consistency workloads

`lein run test-all-sc ...` runs the `scylla.sc.*` workloads
`sc-register`, `sc-wr-register`, `sc-list-append`, `sc-batch-isolation` and `sc-set` against a
cluster that is already installed, on a keyspace created with `consistency = 'global'`
(`--no-sc` makes it eventually consistent: the canary, which must fail). Every write is sent
once and a timed-out write stays `:info`; see `scylla.sc.client`.

Workloads ported from other Jepsen suites, adapted so every statement touches one
partition and uses no `IF`, counter or index. The donors are namespaces of jepsen-io/jepsen
(`jepsen.tests.*`), jepsen-io/yugabytedb, jepsen-io/tidb and jepsen-io/cockroachdb. All but
`sc-set` run only when named with `--workload` (`scylla.core/sc-extra-workloads`): they add
coverage more than power to find a bug.

- `sc-set`: `jepsen.yugabyte.set` with `set-full` `{:linearizable? true}`; an element is a
  clustering row; every set is read once more after the nemesis heals (lost writes).
- `sc-causal-reverse`: `jepsen.tests.causal-reverse` (CockroachDB "comments"); a write must
  not be visible without a write that completed before it began. Reads one partition.
- `sc-sequential`: `tidb.sequential` / `jepsen.cockroach.sequential`; one key's subkeys are
  separate partitions, so this is the one workload whose ops span tablets and Raft groups.
- `sc-long-fork`: `jepsen.tests.long-fork` (YugabyteDB, TiDB, Dgraph); a group of keys is one
  partition.
- `sc-multi-key-acid`: `jepsen.yugabyte.multi-key-acid`; Knossos over BATCH writes and `IN`
  reads in one partition, plus a final read of every key.

`sc-set` and `sc-multi-key-acid` put 2 clients per node on a key, and `sc-register`,
`sc-wr-register` and `sc-list-append` 5 clients: the concurrency must be a multiple of
both. `--concurrency 10n` fits every SC workload: pass it to `test-all-sc`.
Run the five ported workloads with `--rate 1000`: at the default rate of 10 they test little
([doc/running.md](doc/running.md), Load). Its Faults section says which `--kill-targets` each
of them can judge.

Also from Jepsen: the `packet` fault (`jepsen.nemesis.combined`, tc netem delay, loss,
corruption, duplication, reordering, rate) and `checker/log-file-pattern`, which fails a
`--no-install-scylla` run when this test's Scylla journal shows an abort, an assertion, a
segfault, `committed entries are missing` or `Startup failed` (but not a refused rejoin of a
node that left: that is the harness).

`--lazyfs` (`jepsen.lazyfs`): the kill fault also drops every write the node did not fsync,
as a power loss would. The nodes' `/var/lib/scylla` must be a lazyfs mount (setup fails
otherwise): start the cluster with `JEPSEN_LAZYFS=1 bash docker/bin/env-recreate`. Two things
make lazyfs usable under Scylla, both reproduced in `docker/node/lazyfs/`:

- lazyfs 0.3.0 (and its master) returns a cached block's length from before a truncate, so
  Scylla reads garbage past the end of a small sstable component and quarantines it;
  `read-to-eof.patch` fixes the read.
- FUSE does not send a sync for an `O_DIRECT|O_DSYNC` write that Linux AIO completes
  asynchronously, and that is how the commitlog writes its preallocated segments by default.
  lazyfs nodes run with `commitlog_use_o_dsync: false`, so these runs test the commitlog
  path that calls fdatasync, not the default `O_DSYNC` one.

lazyfs creates every file as the user it runs as, root (an unprivileged FUSE mount fails in
the Docker nodes), and Scylla refuses files it does not own, so Scylla runs as root on lazyfs
nodes. lazyfs holds a backing file open for every file Scylla opens: its unit needs a high
`LimitNOFILE`, or a memtable flush fails with "Too many open files" and Scylla aborts. It
runs with one FUSE thread (`-s`): with several, an `ftruncate` under load never returned and
left Scylla unkillable.

A write is lost only when a majority of its replicas lose it together, so run with
`--kill-targets majority,all`, and with `--nemesis-interval 60`: a start of all lazyfs nodes takes
10 to 60 s, and with the default 10 s the cluster serves almost nothing. An eventually consistent
keyspace is no canary here: its commitlog holds writes in memory until the periodic sync, so a
kill of every replica loses acknowledged writes with or without lazyfs. The canary is the
default `commitlog_use_o_dsync: true` on the lazyfs nodes, which FUSE leaves unsynced: set it in
`/etc/scylla/scylla.yaml` on every node, restart Scylla and run `sc-set` with `--lazyfs
--kill-targets all`. The first all-node kill then loses the schema changes acknowledged at
setup. On a fresh cluster the nodes replay no schema mutations and every later op fails with
"Keyspace 'jepsen_sc' does not exist". (An earlier run, on a cluster that still had the table
of a run before it, failed with "unconfigured table".) No final read succeeds, so the run is
no pass, while the same run without `--lazyfs`, or with `commitlog_use_o_dsync: false`, is
valid.

Not ported, and why:

- Need LWT/CAS: cas-register, YugabyteDB single-key-acid (without CAS it is `sc-register`),
  etcd lock, Dgraph upsert.
- Need counters or read-modify-write: counter, YugabyteDB/CockroachDB/TiDB/FaunaDB monotonic
  and multimonotonic, bank (below).
- Need multi-partition transactions or atomic multi-partition reads: G2, Adya; causal-reverse
  and long-fork across partitions.
- Need secondary indexes or materialized views: Dgraph delete, the YCQL index variants.
- Need paged reads: FaunaDB pages, which checks the isolation of paginated reads. An SC read
  is not paged; the unpaged form of the check is `sc-batch-isolation`.
- Need a change feed: etcd watch. CDC is rejected in a strongly consistent keyspace.
- Tests DDL, not table data: TiDB table (a row inserted right after `CREATE TABLE`).
- Need a queue API, which Scylla has not: Kafka/queue.
- `jepsen.tests.causal`: its model needs positions issued by the database; per-key
  read-your-writes is in `sc-register`.
- Elle append and wr: already `sc-list-append` and `sc-wr-register`.

There is no bank workload. A bank transfer is a read-modify-write that is atomic only with
compare-and-set or a counter, and Strong Consistency tables reject both (LWT `IF` and counter
columns), while `SET v = v - ?` exists for counters only. On a correct SC cluster two
concurrent transfers lose an update and the invariant breaks, so the test could not tell a bug
from the model.

## Eventually consistent workloads

`cas-register`, `counter`, `list-append`, `wr-register`, `mv` and the batch and collection
workloads test eventually consistent tables with LWT, counters and collections, which SC tables
reject. They run on the local cluster too: `lein run test-all` or `lein run test -w NAME` with the
same options as above. Their keyspace uses vnodes, not tablets. `cas-register` needs
`--concurrency` to be a multiple of 10.

An example from the original tests, on Scylla 4.2 with a Jepsen environment of Debian nodes:

```
lein run test -w list-append --concurrency 10n -r 100 --max-writes-per-key 100 --nemesis partition
```

This runs a single test using the `list-append` workload, which uses SERIAL reads, and LWT `UPDATE`s to append unique integers to CQL lists, then searches for anomalies which would indicate the resulting history is incompatible with strict serializability. The test uses ten times the number of DB nodes, runs approximately 100 requests per second, and writes up to 100 values per key. During the test, we introduce network partitions. For version 4.2, this might yield something like:

```clj
  :anomaly-types (:G-nonadjacent-realtime
                  :G-single-realtime
                  :cycle-search-timeout
                  :incompatible-order),
  ...
  :not #{:read-atomic :read-committed},
  :also-not
  #{:ROLA :causal-cerone :consistent-view :cursor-stability
    :forward-consistent-view :monotonic-atomic-view
    :monotonic-snapshot-read :monotonic-view
    :parallel-snapshot-isolation :prefix :repeatable-read :serializable
    :snapshot-isolation :strict-serializable
    :strong-session-serializable :strong-session-snapshot-isolation
    :strong-snapshot-isolation :update-serializable}},
 :valid? false}

Analysis invalid! (ﾉಥ益ಥ）ﾉ ┻━┻
```

Use `lein run test -w ...` to run a single test. Use `lein run test-all ...` to
run a broad collection of workloads with a variety of nemeses. You can filter
`test-all` to just a specific workload or nemesis by using `-w` or `--nemesis`.

As with all Jepsen tests, you'll find detailed results, graphs, and node logs
in `store/latest`. `lein run serve` will start a web server on port 8080 for
browsing the `store` directory.

Most tests are tunable with command line options. See `lein run test --help`
for a full list of options.
