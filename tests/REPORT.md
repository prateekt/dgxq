# dgxq test report

- commit: `1e181fe`
- date: 2026-12-03 17:37:56 PST
- python: 3.14.3
- result: 655 tests (1 skipped) in 34.7s: **OK**

## Phases

| phase | tests | failed | time | exit criterion |
|---|---|---|---|---|
| Cleanup and reaping (`cleanup`) | 80 | none | 56s | After any end path (done, failed, cancelled, timed out, killed) no process, model, container or RAM is left that the job started, and anything that would not go is reported. |
| Lanes and the benchmark protocol (`bench`) | 37 | none | 69s | A bench runs alone on a quiet box, every sample is recorded, and a contaminated or partial run is marked invalid. Lanes never block each other except through the bench barrier. |
| Resilience and self-protection (`resilience`) | 114 | none | 65s | A daemon or host restart, a thermal event, a bad database or a full disk never loses or corrupts a job silently. |
| Agent safety and ergonomics (`agents`) | 79 | none | 49s | One agent cannot starve or cancel another, retries are safe, and every refusal says what to do next. An older daemon is refused before anything is queued. |
| Deploy, documentation and the harness (`ops`) | 31 | none | 62s | A deploy is verified and reversible, the documentation lists every command and flag, and the test sandbox never touches the real machine. |
| Hold, free/busy and notifications (`people`) | 77 | none | 29s | A person holding the box is always honoured, busy and free are reported exactly, and what needs attention is surfaced without noise. |
| Stage timers, reports and provenance (`evidence`) | 67 | none | 21s | A result carries what produced it: stage times and power, code and data identity, and a wrong or partial dataset marks a bench invalid. |
| Workspaces, stacks and several machines (`environments`) | 53 | none | 25s | A job gets the exact commit and packages it asked for, a compose stack is torn down only by the one that started it and only when nobody else uses it, and a token never leaves its file. |
| Models, usage, progress and reservations (`capacity`) | 83 | none | 34s | What fits is decided by the rule that admits it, energy is never invented, and a reservation never lets a second agent in. |
| Preflight and failure triage (`early`) | 29 | none | 4s | A job that cannot run is refused with the reason before it queues, and a failure names its cause only when the log makes it plain. |
| Chaos and soak (`soak`) | 5 | none | 14s | Seeded random dependency graphs and many agents at once finish with every job accounted for. |

## Coverage of core modules

Target: 90% of statements. Measured in-process only (a daemon started as a subprocess is not counted).

| module | statements | missed | covered |
|---|---|---|---|
| store | 378 | 25 | 93% |
| worker | 719 | 53 | 93% |
| server | 480 | 31 | 94% |
| reaper | 291 | 17 | 94% |
| bench | 322 | 23 | 93% |
| freeness | 79 | 1 | 99% |
| workspace | 209 | 15 | 93% |
| stacks | 110 | 3 | 97% |
| models | 59 | 3 | 95% |
| usage | 60 | 3 | 95% |
| progress | 62 | 2 | 97% |
| reservations | 88 | 4 | 95% |
| preflight | 83 | 0 | 100% |
| triage | 29 | 0 | 100% |
| notify | 108 | 2 | 98% |
| ergonomics | 83 | 2 | 98% |
| targets | 76 | 0 | 100% |
| durable | 25 | 0 | 100% |
| ollama | 75 | 0 | 100% |
| runtimes | 71 | 0 | 100% |
| housekeeping | 59 | 0 | 100% |
| stages | 70 | 5 | 93% |
| provenance | 102 | 6 | 94% |
| report | 210 | 3 | 99% |
| fairness | 16 | 0 | 100% |
| auth | 63 | 2 | 97% |
| docker | 88 | 4 | 95% |

## Slowest tests

- 9.4s `test_deploy.ActivateTest.test_a_daemon_that_does_not_come_up_is_rolled_back`
- 8.4s `test_chaos_faults.WorkerSurvivalTest.test_a_flood_of_instant_failures_leaves_every_job_accounted_for`
- 7.4s `test_deploy.StageTest.test_an_idle_box_is_not_counted_as_a_running_job`
- 7.2s `test_deploy.StageTest.test_hand_edited_spark_files_are_refused`
- 7.1s `test_deploy.ActivateTest.test_idle_old_daemon_is_upgraded_with_a_verified_backup_and_the_old_tree_kept`
- 6.0s `test_bench.BenchTest.test_cancel_while_waiting_for_quiet_box_stops_cleanly`
- 6.0s `test_deploy.ActivateTest.test_an_unreadable_database_stops_the_deploy_before_anything_changes`
- 5.8s `test_resilience.AdoptionTest.test_a_job_can_be_handed_over_twice`
- 5.8s `test_deploy.ActivateTest.test_a_job_that_starts_after_staging_stops_the_swap`
- 5.6s `test_deploy.ActivateTest.test_a_first_install_with_no_previous_tree_works`
