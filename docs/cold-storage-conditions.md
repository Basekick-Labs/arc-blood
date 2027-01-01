# Switching moves to cold storage on: the conditions

A draft for the PR that does it. State: 1 January 2027.

With a license for tiering and `tiered_storage.cold.enabled`, old files now move to the bucket, by the schedule or on request. Nothing changes for a server without these settings.

The change in the code is small: `MOVES = true` in `app/main.blood`, the line for `tiered_storage.enabled` out of `IDLE` in `pkg/arc_config/check.blood` with its test, and `scripts/build_moves_test.py` no longer sets `MOVES`. New is the page `docs/cold-storage.md`. This PR is where the conditions are counted.

## Conditions

| # | Condition | Met by | What that does not cover |
|---|---|---|---|
| 1 | `before_delete` in all three places of lifecycle | #287 for all three. #350 keeps it for what is being copied when a database goes | |
| 2 | Writes know the types of columns that are only in cold files | #283, #345; `types_from_cold` in `cold_moves.py` | tried over HTTP with one decimal column; the other types only in package tests |
| 3 | A backup leaves out hot copies that do not count, and counts what it lacks | #303 | no backup runs during the moves in `cold_moves.py` |
| 4 | A server whose `arc.db` knows of cold files without their lists does not start | #305, `go_traces`; start checks | two losses at once: the list, and its rows in `arc.db` |
| 5 | Kills during moves, with a store that loses and repeats answers | #345, `cold_moves.py kill,lose` in CI, seed 1. Locally also seed 6, and 24 kills around the first takeover of the store, by hand (text of #364) | the process is killed, not the power cut: that is only in package tests, with a model of a disk that loses what was not synced. Three tables with six files each. SeaweedFS, not AWS. Nobody writes, compacts or deletes meanwhile |
| 6 | A stopped server that goes on later (SIGSTOP) | #345, #364, `cold_moves.py stop` in CI | the times of the protocol are divided by 300 in the test server. A paused VM whose clock stands still |
| 7 | Go Arc on the same data directory and bucket | run by hand on 2027-01-01: the port moved 24 files, Go read all counts right and moved 6 of its own, then the port refused to start and named the table | by hand, on one machine, not in CI. Go's files are not taken over |
| 8 | The deletion of a database takes cold files along | #350, and killed at each step in #354 | the lists in #354 are written by the script, not by a real move |
| 9 | Retention takes old cold files out | #362 | no kill test of its own; the write of the list is the one that the other kill tests cover |
| 10 | DELETE beside cold files says what stays | #343 | |
| 11 | DELETE of whole cold files | #374 | |
| 12 | Names and sizes of cold files in the database routes | #388 | |
| 13 | Lists of cold files in a backup | **open**: functions in #361; backup, restore and a kill test follow | |
| 14 | A restore after the loss of the data directory, tried end to end | **open**, with 13: lose the directory, restore, count, claim, move on | |
| 15 | `status` says when this server has not claimed the store, with the command | #391 | |
| 16 | The hot copy goes only while the store has the object that the upload made (ETag) | #408, `cold_moves.py swap` in CI | bytes that change on the store's own disks. ETags of real S3, and with SSE-KMS: with B |

## Found while writing this: not on the list so far

| | What | Proposal |
|---|---|---|
| A | Lost objects are named, and given up only by an explicit second call | done: #384. It needs a license, and the owner decides whether that stays |
| B | **AWS was never tried**, only SeaweedFS. Everything rests on conditional writes, on `settle` after a lost answer, and on listings | a condition: one run of `cold_store.py` and of moves against a real bucket, with kills. It needs an account and costs little. The owner decides |
| C | Moves beside writes, compaction, retention, deletes, queries and backups | #389, two minutes in CI. Half an hour by hand passed: 983,988 rows, 218 files moved, no wrong answer. Three hours are open |
| D | One `HEAD` per cold file in every query, where Go Arc sends none | done: #385 |
| E | Many files | measured on 2027-01-01 with a build from before #385: 10,000 files of one table moved in 413 s, all counts right, list 2.1 MB, memory 776 MB at most. A query of one day takes 0.54 s then (0.015 s when hot), and up to 5.4 s while files move. Most likely the copies of the list in each query; to be fixed and measured again |
| F | The spec promised what is not there | done: #369 |

## From the last review

| # | Condition | State |
|---|---|---|
| E2 | A table whose list is full (4 MiB, about 15,000 files): one clear line, its name in the status, everything moved stays readable, other tables go on. By reading, each day gives a warning of its own in every round, and the status says nothing | **open** |
| M1 | Two processes on one data directory for a moment: rows vanish or count twice. An exclusive lock | #410 |
| M3 | The start says how much the first round will move, when, and that files do not come back | **open** |
| M4 | The page: dry_run first, one table by hand (to be run once before it is written), stop, no way back, no older build, no rules in the bucket, versioning | **open** |
| | `cold_store.py` and `database_kill.py` once with `target/moves/arc` | **open** |
| | Live: cold.enabled=false with lists, full disk in a move, a database made again that moves | #421, a draft |

Changes together with `MOVES`: app/main.blood; arc_config/check.blood:38; app/tiering_tests.blood:58; endurance.py (EXPECTED); build_moves_test.py; docs/gaps.md row 5; README row; tiering.md line 3 and "built, switched off"; heads of cold_store.py and database_kill.py.

## Configuration matrix

| Configuration | Reaches the new code? | Preconditions |
|---|---|---|
| Defaults (tiering off) | no | `cold` is false, so `moves` is |
| Tiering on, no cold store | no | the same. The warning at the start has to say why nothing moves |
| Tiering on, cold store, no license | only the clean-up | `left_cold`; the start says that no more files move |
| Tiering on, cold store, license | yes | `Cold` is loaded before the first round |
| Data on S3 | no | no cold store is opened beside it |
| Tiering off, cold store still set | reads and the clean-up | as without a license |
| `migration_batch_size`, `migration_max_concurrent` at 0, 1 and above the limits | yes | `policies.blood` gives them usual values and ends |
| `migration_timeout` very short | yes | a round ends, the next one goes on |
| `s3_prefix` empty | yes | `_arc_tiering/` and the tables are at the top of the bucket |
| `hot_only` for one database | its files stay | read again before each batch |
| With Iceberg export | tables that it publishes stay hot | asked before the copy and at the switch |

Before the merge the built server runs with each row at a value other than the default.

## Invariant delta

| Change | What held before | Who relied on it | Still true? |
|---|---|---|---|
| `MOVES` is true | no list had an entry unless a test put it there | every unit that changes hot files | conditions 1 to 13, each in its own PR |
| | `tier_files` had no `cold` row of this port | the check at the start, the routes | condition 4 |
| | the data directory alone was the database | backup, restore, the operator | no. That is what the page is for, and 13 to 15 |
| The warning for `tiered_storage.enabled` goes | an operator was told that nothing moves | nobody in the code | replaced by what the start says about the store and the license |

## Going back

`MOVES = false` in a later version stops new moves, but must keep the clean-up. Today the constant switches that off too (`moves` is `cold && MOVES`); reading goes on. So once this is released, the way back is `tiered_storage.enabled = false` by the operator, not the constant.

## Rule for app/
No `if on { provide {A} {rest} } else { provide {B} {rest} }`: Blood compiles the rest once for each branch. One layer that decides at run time.
