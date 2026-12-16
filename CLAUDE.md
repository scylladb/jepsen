# Jepsen tests for ScyllaDB Strong Consistency tables

AI agents develop and run this repository. The goal is to find ScyllaDB bugs.

It holds two sets of tests, and both are kept:

- **SC**: Strong Consistency (raft-replicated) tables. The current focus; most of these docs are
  about it.
- **EC**: eventually consistent tables with LWT, counters, collections and batches. The original
  tests. Run with `test-all`; so far only smoke-tested here ([doc/debt.md](doc/debt.md)).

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
   review by an agent that sees the diff and not your reasoning. A harness bug you do not fix now
   becomes a Jira bug under the epic in `settings.env`: propose it to the user.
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
- Enable the pre-commit hook once per clone: `git config core.hooksPath .githooks`. It runs the
  unit tests when a commit touches the Clojure code. Do not skip it with `--no-verify`.
- Never commit `store/`. It holds raw run data, gigabytes per hunt.
- Keep scripts in the repository, not in a temp directory.
- Test the newest Scylla master unless the user names another build. Start every task with
  `docker/bin/update-scylla`; after that the version must not change until the task ends.
- There is one cluster per machine. Before you recreate it, check that no other session uses it
  ([doc/running.md](doc/running.md)).
- Run anything longer than about 2 minutes in the background.
- Run the extra SC workloads (`scylla.core/sc-extra-workloads`) only when the user names them,
  never as part of a hunt round.
- Save the machine's resources. Five nodes, no more. Use the shortest run that answers the
  question. Tear the cluster down when the task ends.
- Stop and reassess after two failures in a row of the same step.
- A write is sent once. A timed-out write is "outcome unknown" (`:info`), never a failure. No
  client timestamps. Details in doc/harness.md.
- Give every failed or odd run to a separate triage agent. Spot-check its claims against the
  journal before you record them.
- Report short, in plain words. Report only what the reader can open and act on.

## Agents

| Agent | Use it for |
| --- | --- |
| `jepsen-clojure` | one harness change, with its checks |
| `jepsen-reviewer` | cold review of a Clojure diff, before it is accepted |
| `jepsen-triage` | triage of one run: harness, known Scylla bug, or new |

## Map

| Path | What |
| --- | --- |
| `src/scylla/sc/` | SC workloads, client and DB: `sc-register`, `sc-wr-register`, `sc-list-append`, `sc-batch-isolation`, and `sc-set`, `sc-causal-reverse`, `sc-sequential`, `sc-long-fork`, `sc-multi-key-acid`, ported from other Jepsen suites |
| `src/scylla/nemesis.clj`, `src/scylla/core.clj` | faults and the CLI, shared by SC and EC |
| `src/scylla/*.clj` (the rest) | the EC workloads and their client |
| `docker/` | the local cluster and the run scripts |
| `settings.env` | the Jira epic for harness bugs, and which Scylla to test |
| `doc/hunts/` | the log of the hunt in progress. Finished hunts are one table in doc/hunt.md |
| `store/` | run data, never committed |
