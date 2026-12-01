# Jepsen tests for ScyllaDB Strong Consistency tables

AI agents develop and run this repository. The goal is to find ScyllaDB bugs in Strong
Consistency (SC, raft-replicated) tables.

Every test runs on this machine, on the Docker cluster in `docker/`. SCT (scylla-cluster-tests,
the cloud test framework) is out of scope: do not restore or extend the SCT Jepsen jobs or the SCT
integration.

## What to expect

- The tests are randomized and non-deterministic. The same command gives a different run each time.
- The harness is poorly written. Expect to fix it.
- A green run proves little. A red run is not yet a Scylla bug.
- The checkers have confirmed no Scylla anomaly so far. The bugs were found by injecting faults,
  restarting every node at the end of a run, and reading the node logs.

## The loop

1. **Run** a test: [doc/running.md](doc/running.md). Always finish with the restart check.
2. **Read the logs, whatever the verdict**: `results.edn`, the history, and the `scylla-server`
   journal of every node. [doc/triage.md](doc/triage.md) says what to look for.
3. **Decide where the problem is.** Apply the known-bug table in doc/triage.md before you call
   anything new.
4. **If it is Jepsen** (harness, nemesis, checker, client, environment): fix the test.
   [doc/harness.md](doc/harness.md) has the rules. Every Clojure change gets a cold review: a
   review by an agent that sees the diff and not your reasoning.
5. **If it is Scylla**: write a deterministic reproducer for `test.py`, Scylla's own test runner
   ([doc/reproducer.md](doc/reproducer.md)). Then estimate the size of the fix.
   - Simple: write the fix and prove it with the reproducer.
   - Not simple (many changes, or it needs an architectural decision): say so explicitly and do
     not attempt it.
6. **Either way, propose an issue to the user.** Check Jira for duplicates first. The user files it
   or approves it.

A bug hunt is this loop run in rounds: [doc/hunt.md](doc/hunt.md).

## Rules

- Do not ask before local work: runs, harness fixes, local commits, reproducers. Ask before
  anything that leaves the machine. The list is in
  [doc/reproducer.md](doc/reproducer.md#publishing).
- Never commit `store/`. It holds raw run data, gigabytes per hunt.
- Keep scripts in the repository, not in a temp directory. The hunt's runner scripts were lost to a
  nightly `/tmp` cleanup once.
- Run anything longer than about 2 minutes in the background.
- Stop and reassess after two failures in a row of the same step.
- A write is sent once. A timed-out write is "outcome unknown" (`:info`), never a failure. No
  client timestamps. Details in doc/harness.md.
- Give every failed or odd run to a separate triage agent. Spot-check its claims against the
  journal before you record them.
- Report to the user in Russian, short, in plain words. Report only what the reader can open and
  act on. Files in this repository are in English.

## Agents

| Agent | Use it for |
| --- | --- |
| `jepsen-clojure` | one harness change, with its checks |
| `jepsen-reviewer` | cold review of a Clojure diff, before it is accepted |
| `jepsen-triage` | triage of one run: harness, known Scylla bug, or new |

## Map

| Path | What |
| --- | --- |
| `src/scylla/sc/` | SC workloads, client and DB: `sc-register`, `sc-wr-register`, `sc-list-append`, `sc-batch-isolation` |
| `src/scylla/nemesis.clj`, `src/scylla/core.clj` | faults and the CLI, shared with the old workloads |
| `src/scylla/*.clj` (the rest) | old LWT workloads. Not maintained: [doc/debt.md](doc/debt.md) |
| `docker/` | the local cluster and the run scripts |
| `doc/hunts/` | hunt logs |
| `store/` | run data, never committed |
