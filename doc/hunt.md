# How a bug hunt is run and stopped

A hunt is the loop from [CLAUDE.md](../CLAUDE.md) run in rounds, with a log.

## A round

One round is one fault mix run with each of the four workloads, each test on a fresh cluster with
the restart check. `docker/bin/run-batch` does this ([running.md](running.md)). A round with
3600 s tests takes 4 to 5 hours; run it in the background.

```bash
mkdir -p store && JOBS='restart,pause,partition|--leave-db-running --max-writes-per-key 64 --rate 200|3600' bash docker/bin/run-batch > store/r51.log 2>&1
```

Before a round:

- Read [what has been covered](#what-has-been-covered) and the last rounds in the log. Do not
  repeat a mix on the same Scylla build, and do not rerun a mix that only hits a known blocker.
- Check the Jira status of the blockers the mix can hit, and the Scylla version under test
  (`docker exec jepsen-n1 scylla --version`, also in each `== ` line of the batch log).
- Write the round's header into the log: the mix, the load, the time limit, why this mix.

After each test of the round, not at the end of the round:

1. Add its row to the log (`docker/bin/hunt-rows`).
2. Read the logs ([triage.md](triage.md), section 1), also when the test is green.
3. Anything that is not clean goes to a `jepsen-triage` agent, one agent per run. Give it the run
   directory and the facts, not your guess. Spot-check its answer against the journal.
4. Add the result to the log, with the verdict in bold.

Fix harness bugs between rounds. A harness fix gets its cold review before the next round uses it.

## A new fault

1. Write it ([harness.md](harness.md)) and get a cold review.
2. Run it alone for a round.
3. Run it in a mix of faults that run clean on the current build, for example
   `pause,partition,restart`, plus the earlier new faults.
4. Run every fault together.

## The stop rule

Stop the hunt after **three rounds in a row with nothing new**. "New" means a Scylla bug that is
not in Jira, or a harness bug. A known bug with a new trigger is not new. Write the stop-rule
state at the end of each round's summary, for example "r48 and r49 found nothing new (2 of 3)".

Stop earlier and ask the user when every remaining mix is blocked by known bugs. That is a
plateau, not a clean result: say which bugs block what.

## The log

One file per hunt: `doc/hunts/<YYYY-MM-DD>-<topic>.md`. Commit it as the hunt goes; it is the
memory of the hunt and the next session reads it first.

The log must stay small:

- One table row per run. A clean run gets no more than that row.
- A run that is not clean gets one bullet of at most three lines: what, the verdict in bold, the
  next step. The lead saves the full triage note as `triage.md` in the run directory under
  `store/`.
- `doc/hunts/` holds only the hunt in progress. When a hunt stops, fold it into the table in
  [what has been covered](#what-has-been-covered) and delete its file in the same commit. Git
  keeps the old text.
- That table has one row per fault mix. A rerun of a mix on a newer build replaces its row.

```markdown
# Hunt: <topic>

Scylla <version from env-recreate>. Harness <branch> at <commit>. 5 nodes.

## Round 51 (2026-12-02): restart,pause,partition
Mix and why. Load: `--leave-db-running --max-writes-per-key 64 --rate 200`, 3600 s.

| round | workload | nemesis | nodes | time-limit | valid? | ops (ok/fail/info) | vacuous | store dir | notes |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| r51 | sc-register | restart,pause,partition | 5 | 3600 | true | 457843 (432300/22230/3313) | 0/3139 | `sc-register lwt restart,pause,partition/20261202T130413.180Z` |  |

- sc-wr-register: valid, but the n4 stop took 658 s. **New Scylla bug candidate**: a graceful
  stop of a partitioned node waits for TCP to time out. Next: reproduce without Jepsen.

### Round 51 summary
- 4 runs, 4 valid. New: the slow stop on n4. Known: SCYLLADB-4753 in every decommission.
- Stop rule: r51 found a new bug (0 of 3).
```

The rows come from `hunt-rows`:

```bash
python3 docker/bin/hunt-rows 20261202T1300 5 3600 r51
```

"vacuous" is keys or partitions with no successful operation, out of all. The verdicts are `true`,
`false`, `:unknown` and `CRASH (no results.edn)`. When the batch log says `TIMEOUT` for that test,
write `TIMEOUT` in place of `CRASH`.

Issue drafts and Jira comment drafts do not go into the log or the repository. Give them to the
user ([reproducer.md](reproducer.md#publishing)).

## What has been covered

Read this before a round, to avoid doing the same work twice. One row per fault mix, with the
newest build it ran on. "Nov" means the hunt of November 2026: 50 rounds, 306 runs, about 22
million operations, on builds `2027.1.0~dev-0.20261102` and `0.20261104`. A mix is worth a rerun
when the build has a fix for what blocked it.

| Mix | Build | Result |
| --- | --- | --- |
| `pause`, `partition`, `kill`, alone and together, up to 3600 s at rate 500 | Nov | clean, about 6 million operations, no node lost. This was the plateau |
| anything with `clock` | Nov | every run ends with nodes that cannot start: SCYLLADB-6011 |
| topology changes with `kill`, or followed by any restart | Nov | SCYLLADB-5657 |
| topology changes under load, with pauses or at a high rate | Nov | SCYLLADB-4753; also 3841, 5079, 6087, 6088, 6089, 6066 from membership with kills and clock |
| `restart` alone (r44) | Nov | nothing new; slow stops behind 4753 |
| `restart` in the mix (r45) | Nov | found SCYLLADB-6334 |
| `rf` alone (r46) | Nov | 5657 in all four workloads, 4753 in one: new triggers, no new bug |
| `rf` in the mix (r47) | Nov | found SCYLLADB-6327 |
| `schema` alone (r48), in the mix (r49) | Nov | nothing new |
| every fault together without `kill` and `clock` (r50) | Nov | first reproduction of SCYLLADB-5027; nothing new, the hunt stopped |
| `partition`, `sc-register` only, 300 s; no faults, 30 s | 0.20261130 | clean. The first run on this build after the racks change |
| the ten EC workloads, no faults, 30 s each | 0.20261130 | nine valid; `mv` invalid, as its code expects |
| `rf` alone, `sc-register`, 120 s | 0.20261130 | clean: 12 changes between 3 and 2 racks, all `:ok` |
| `decommission,repair`, `sc-register`, 120 s; `repair`, `counter`, 60 s | 0.20261130 | clean: two decommissions with wipe and re-add |

Never ran to the end: `kill` together with topology changes and `clock`. That is where a
consistency bug is most likely. It needed fixes for 6011, 5657 and 4753; on 2026-12-01 only 5657
is fixed.
