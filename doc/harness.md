# Changing the harness

Rules for every change to the Clojure code: workloads, client, checkers, faults.

## Where code goes

- SC workloads, the SC client and the SC database layer live in `src/scylla/sc/`. New workloads go
  there.
- Faults are in `src/scylla/nemesis.clj`, the CLI in `src/scylla/core.clj`. Both are shared by the
  SC and the EC workloads.
- The EC workloads (`cas_register`, `counter`, `list_append`, `wr_register`, `mv`, `batch*`,
  `collections/`, `write_isolation`) and their client `client.clj` are kept. They use LWT,
  counters or collections, which SC tables reject, so they run on eventually consistent keyspaces
  only. Do not break them, and do not mix their code into `sc/`.

## The client rules

A broken rule here does not crash. It makes the checker report a bug that is not there, or miss
one that is.

1. **A write is sent exactly once.** The driver never retries: `never-retry` is hard-wired. Every
   statement is marked non-idempotent. Speculative execution stays off. No loop re-sends a write
   on an error. A second send is a second write that the history does not know about.
2. **A timed-out write is "outcome unknown"**, recorded as `:info`, never as `:fail`. `:fail`
   claims the write did not happen, and on SC it may have. A read may become `:fail` on any
   error. A write becomes `:fail` only when the error says it was never started: no host
   reachable, or `Unavailable`.
3. **No client timestamps.** SC decides the order and rejects `USING TIMESTAMP`. The client uses
   `ServerSideTimestampGenerator`.
4. **Reads and writes at QUORUM.** SC rejects writes at the driver default LOCAL_ONE. A read at
   ONE is not linearizable by design.
5. **Retries are for DDL only**: `retry-each` around `CREATE` in `setup!`, nowhere else.
6. **Every statement goes through `scylla.sc.client/execute`**, and `with-errors` wraps `invoke!`.

What SC tables reject: LWT (`IF`), counters, `USING TIMESTAMP`, SERIAL reads, batches over more
than one partition, materialized views, secondary indexes, CDC. Lists work (`sc-list-append`).

## Checks before a change is accepted

Run them in the control container. "It compiles" is never enough.

1. Unit tests: `bash docker/bin/unit-tests`. Expect `0 failures, 0 errors`. They need no
   cluster. The pre-commit hook runs them for every commit that touches `src/`, `test/` or
   `project.clj`; enable it once per clone with `git config core.hooksPath .githooks`. There is no
   CI for this repository yet.
2. A short real run of what you changed, on a fresh cluster: `:valid? true` on SC
   ([running.md](running.md)).
3. For a workload, client or checker change: the canary must still be `:valid? false`.
   `sc-batch-isolation` is the exception: it has no failing canary.
4. A cold review by the `jepsen-reviewer` agent. Give it the diff and nothing about your
   reasoning. Fix its findings or answer each one; then commit.

Commit in small commits. The message says what the harness did wrong and what it does now.

## A new workload

Copy `src/scylla/sc/register.clj` (Knossos, one row per key) or `src/scylla/sc/wr_register.clj`
(Elle, single-partition batches). Register it in `scylla.core/workloads`, and in `sc-workloads`, or in `sc-extra-workloads` if
it adds coverage more than power to find a bug.
Tables go into keyspace `scylla.sc.db/keyspace`, which is dropped and created for each run. Ship
it with its canary run.

- Knossos treats a `nil` read as unknown: `sc-register` maps "no row" to -1.
- Elle takes `nil` as the initial version.
- Knossos cost grows fast with the number of unknown-outcome writes on one key. Keep keys
  short-lived and the clients per key few.

## A new fault

Lessons from the faults written so far:

- **Record the result of every fault in the history**, per node: restarted, crashed, not up,
  refused. The triage reads it there.
- **Check for a crash before anything else.** A node that crashed on SIGTERM and came back looks
  like a clean restart. systemd's `code=dumped` and `code=killed` with ABRT or SEGV are crashes.
- **Wait longer than Scylla's own bound.** Scylla waits up to 300 s in a shutdown; the harness
  waits 330 s. A shorter wait reports a healthy node as down.
- **Read the state back from Scylla** after a change (`system_schema`, `nodetool status`). Do not
  trust the return code.
- **Heal the network and resume paused nodes before a topology change**, and wait for it to
  finish before the next one.
- **Never wipe or kill a node that is still a member.** One wiped live member blocks every later
  join.
- **Match a refusal only on the `Startup failed` line**, and only on lines newer than your own
  action. Old journal lines stay in the journal.
- **Do not use `cu/grepkill!`.** Its `pgrep -f` matches its own pipeline. Signal Scylla with
  `systemctl kill --kill-whom=main`.
- A DDL statement sent through an isolated node blocks the nemesis thread until its timeout. That
  is accepted for `rf` and `schema`.
