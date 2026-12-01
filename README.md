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

`lein run test-all-sc --no-install-scylla ...` runs the `scylla.sc.*` workloads
(`sc-register`, `sc-wr-register`, `sc-list-append`, `sc-batch-isolation`) against a
cluster that is already installed, on a keyspace created with `consistency = 'global'`
(`--no-sc` makes it eventually consistent: the canary, which must fail). Every write is sent
once and a timed-out write stays `:info`; see `scylla.sc.client`.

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
