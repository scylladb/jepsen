# From a Scylla finding to a reproducer, a fix and an issue

A Jepsen run is random. Nobody can debug or fix against it. Every Scylla finding becomes a
deterministic test in `scylladb/scylladb`, directory `test/cluster`, run by `test.py`.

## 1. Understand it first

1. Reproduce it without Jepsen: a shell script against the local containers, no workload. This
   removes the harness from the picture. Run it several times and record the hit rate, for
   example "2 of 6". Do it before the next test recreates the cluster.
2. Find the mechanism in the Scylla source at the commit of the build under test. Name the files
   and functions.
3. Check Jira for duplicates. Search for the log line, the function names and the symptom. Write
   down the closest issues and why each is not this one.

## 2. The reproducer standard

- **A bug case and a control.** One test, two parameters. The control is the same scenario
  without the trigger and must pass. It proves the test fails for the right reason.
- **The test asserts the correct behaviour.** It fails on today's build and will pass once the
  bug is fixed. No `expected_error`.
- **`skip_bug` on the bug case**, with the Jira link. The link is checked when tests are
  collected: a placeholder key aborts the whole run. Leave the mark out until the issue exists.
- **`skip_bug` is a real skip.** A marked test does not run. Measure the bug case with the mark
  removed, and put it back before you commit.
- **Counts, not "it fails".** Run each case 5 times: bug case fails 5 of 5 on the unfixed build,
  control passes 5 of 5. Give the binary's commit, the time per run and the failing line.
- **Deterministic.** No sleeps that hope for a race. Use error injections, `server_pause`,
  message injections, log waits.
- **Bounded.** A hang must fail the test within about a minute, with a message that says what
  hung. Clean up in `finally`, or the teardown waits for the leaked operation.

What `test.py` can and cannot do, learned the hard way:

| Need | Use |
| --- | --- |
| cut traffic between two nodes | there is no iptables in the harness. `manager.api.inject_disconnect` plus `server_pause`, or an error injection in the messaging layer |
| a clock that is behind | the `test_clocks_offset_seconds` option on one node |
| SIGKILL | `server_stop(convict=False)` |
| a first boot on the same IP with a new host id | wipe the node's work directory |
| stop a node inside a step | `error_injections_at_startup` with `expected_server_up_state=PROCESS_STARTED`, then `wait_for_injection_enter` |
| a bounded graceful stop | `server_stop_gracefully(timeout=N)` bounds only the client wait. Release the hang yourself, or the manager waits 600 s |
| an operation that never returns | stop the node and gather the task with `return_exceptions=True`; else `after_test` waits about 11 minutes |

## 3. Building and running, on this machine

The Scylla checkout is `~/codebase/scylladb`: `origin` is the fork `temichus/scylladb`,
`upstream` is `scylladb/scylladb`. Read that repository's own instructions first; this is what
worked in November 2026.

- Work in `.worktrees/<name>`, on a branch cut from `upstream/master`.
- A test-only change needs no build: link an existing build, `ln -s /build/<dir> build`,
  `ln -s /testlog testlog`, `touch build.ninja`. `/build` and `/testlog` exist only inside the
  toolchain container; list the build directories there with `ls /build`.
- **One build at a time on this machine.** Before any build check
  `pgrep -fl 'ninja|cmake|cargo build'` and
  `podman ps --format '{{.Command}}' | grep -E 'ninja|configure'`. If one runs, wait. Tests may run
  beside a build. A dev build takes about an hour.
- Run, from the worktree, inside the toolchain container:

  ```bash
  ./tools/toolchain/dbuild -- sh -c 'export UV_PROJECT=$PWD/test UV_PROJECT_ENVIRONMENT=/build/test-dependencies/cpython-314-aarch64-linux-gnu && uv run --locked -- python -m pytest test/cluster/<file>.py --mode dev --tmpdir /testlog/<name> -v --repeat 5'
  ```

- One `--tmpdir` per run. Two runs in one directory wipe each other's logs.
- Logs of failed runs: `/testlog/<name>/dev/failed_test/<test>/scylla-N.log`. `/testlog` is
  inside the podman volume, not on the host. Count failures by the directories there; a long
  output can lose the pytest summary.
- `dbuild` does not see the scratchpad. Pass the commands with `sh -c`.

## 4. Estimate the fix

Say which it is, in the report, in these words.

- **Simple**: a few lines in one place, no change to a wire or disk format, no choice between
  designs. Write the fix. Prove it: the bug case passes 5 of 5 on the fixed build, with the
  `skip_bug` mark lifted in the fix commit. Commit order: the test first, then the fix with
  `Fixes SCYLLADB-N`. Examples: a missing check for an already-left host (SCYLLADB-6066), a missing
  deadline on one RPC verb (SCYLLADB-6327).
- **Not simple**: many changes, a format change, or an architectural decision. Say so explicitly,
  name the decision that is needed, and do not attempt the fix. Publish the test alone. Examples:
  raft log persistence across tablet moves (SCYLLADB-5657), snapshot transfer that is not
  implemented (SCYLLADB-4753).

## 5. Propose the issue

Do this whether or not there is a fix. Give the user a draft, with:

- a title that states the wrong behaviour;
- the build (`scylla --version`) and the impact in one paragraph;
- how it was seen: the fault mix and a timeline of journal lines;
- the steps without Jepsen and the hit rate;
- the mechanism, with files and functions at a commit;
- the duplicate check: what was searched, the closest issues;
- the reproducer and its counts;
- a priority with its reason: is committed data lost, is a node lost, or is it only slow.

The user files the issue or approves it.

A known bug with a new trigger gets one new comment, drafted for the user. A repeat of a reported
trigger gets nothing ([triage.md](triage.md), section 3).

## Publishing

Local work needs no permission. This does, each time, unless the task already gave it:

| Action | Rule |
| --- | --- |
| push a branch to a fork | ask |
| open a pull request | ask. Draft, from the fork, label `backport/none` (`gh api -X POST repos/scylladb/scylladb/issues/<N>/labels -f 'labels[]=backport/none'`). Get a cold review of the diff before the push |
| pull request against `scylladb/jepsen` | ask. That repository is the home of this code. Until the setup for AI contributions is merged there, the work is on a branch of the fork `temichus/jepsen`; after the merge, branches and pull requests go to `scylladb/jepsen` |
| new Jira issue | ask. The user files it or says yes. A bug of the harness goes under the epic `JIRA_EPIC` of `settings.env`, assigned to the user; a Scylla bug never goes there |
| Jira comment | never post one: the connector signs it as Claude. Write the text and give it to the user to paste |
| Confluence edit | ask. After a reproducer PR: one new row on the status page (id 487391248) and the issue key in its list |
| a posted comment, an existing status-page row | never edit. New findings go into a new comment or row |
| a reproducer PR's branch | push only to that branch, after a review |

Words:

- Text on GitHub and Jira does not name Jepsen. It says "local fault-injection testing". The user
  can lift this for one item.
- A report lists only what the reader can open and act on: public branches, unfinished code. No
  local-only branches and no adjacent work by other people.
- Name a pull request with its repository: `scylladb/scylladb#33096`, never "PR 5".
- Explain each term where it is used. Give the source of every number.
- Do not report something as done before you checked it.
