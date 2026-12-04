# dgxq test report

- commit: `2a19541`
- date: 2026-12-03 17:17:46 PST
- python: 3.14.3
- result: 646 tests (1 skipped) in 54.8s: **OK**

## Phases

| phase | tests | failed | time | exit criterion |
|---|---|---|---|---|
| Cleanup and reaping (`cleanup`) | 80 | none | 137s | After any end path (done, failed, cancelled, timed out, killed) no process, model, container or RAM is left that the job started, and anything that would not go is reported. |
| Lanes and the benchmark protocol (`bench`) | 37 | none | 112s | A bench runs alone on a quiet box, every sample is recorded, and a contaminated or partial run is marked invalid. Lanes never block each other except through the bench barrier. |
| Resilience and self-protection (`resilience`) | 105 | none | 102s | A daemon or host restart, a thermal event, a bad database or a full disk never loses or corrupts a job silently. |
| Agent safety and ergonomics (`agents`) | 79 | none | 81s | One agent cannot starve or cancel another, retries are safe, and every refusal says what to do next. An older daemon is refused before anything is queued. |
| Deploy, documentation and the harness (`ops`) | 31 | none | 58s | A deploy is verified and reversible, the documentation lists every command and flag, and the test sandbox never touches the real machine. |
| Hold, free/busy and notifications (`people`) | 77 | none | 52s | A person holding the box is always honoured, busy and free are reported exactly, and what needs attention is surfaced without noise. |
| Stage timers, reports and provenance (`evidence`) | 67 | none | 45s | A result carries what produced it: stage times and power, code and data identity, and a wrong or partial dataset marks a bench invalid. |
| Workspaces, stacks and several machines (`environments`) | 53 | none | 68s | A job gets the exact commit and packages it asked for, a compose stack is torn down only by the one that started it and only when nobody else uses it, and a token never leaves its file. |
| Models, usage, progress and reservations (`capacity`) | 83 | none | 68s | What fits is decided by the rule that admits it, energy is never invented, and a reservation never lets a second agent in. |
| Preflight and failure triage (`early`) | 29 | none | 8s | A job that cannot run is refused with the reason before it queues, and a failure names its cause only when the log makes it plain. |
| Chaos and soak (`soak`) | 5 | none | 22s | Seeded random dependency graphs and many agents at once finish with every job accounted for. |

## Coverage of core modules

Target: 90% of statements. Measured in-process only (a daemon started as a subprocess is not counted).

| module | statements | missed | covered |
|---|---|---|---|
| store | 378 | 25 | 93% |
| worker | 713 | 57 | 92% |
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
| provenance | 102 | 7 | 93% |
| report | 210 | 3 | 99% |
| fairness | 16 | 0 | 100% |
| auth | 63 | 2 | 97% |
| docker | 88 | 4 | 95% |

## Slowest tests

- 9.6s `test_deploy.StageTest.test_hand_edited_spark_files_are_refused`
- 9.6s `test_workspace.WorkspaceJobTest.test_requirements_build_a_virtualenv_once_and_share_it`
- 9.3s `test_deploy.ActivateTest.test_a_daemon_that_does_not_come_up_is_rolled_back`
- 7.3s `test_resilience.AdoptionTest.test_a_job_can_be_handed_over_twice`
- 6.6s `test_host_safety.ThermalLiveTest.test_timeout_does_not_count_time_spent_paused`
- 5.9s `test_cleanup.ReaperTest.test_refused_unload_raises_alert_and_ended_at_excludes_reap_time`
- 5.8s `test_lanes.CleanupAcrossLanesTest.test_container_started_by_a_neighbour_is_not_stopped_by_this_job`
- 5.7s `test_deploy.ActivateTest.test_idle_old_daemon_is_upgraded_with_a_verified_backup_and_the_old_tree_kept`
- 5.7s `test_lanes.CleanupAcrossLanesTest.test_undeclared_model_loaded_beside_another_job_is_deferred_then_cleaned`
- 5.4s `test_chaos_soak.DependencyPropertyTest.test_random_dependency_graph_seed_20261203`
