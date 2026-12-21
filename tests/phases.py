"""The build phases, the test modules that gate each one, and what must be true before a phase counts as done.

`run_all.py --phase NAME` runs one phase, and `--report` lists each phase with its criteria and result.
`test_phases.py` fails when a test module is not assigned to exactly one phase, so a new file cannot go unchecked.
"""

PHASES = [
    ("cleanup", "Cleanup and reaping",
     "After any end path (done, failed, cancelled, timed out, killed) no process, model, container or RAM is left "
     "that the job started, and anything that would not go is reported.",
     ["test_cleanup", "test_residue", "test_units", "test_oom"]),
    ("bench", "Lanes and the benchmark protocol",
     "A bench runs alone on a quiet box, every sample is recorded, and a contaminated or partial run is marked "
     "invalid. Lanes never block each other except through the bench barrier.",
     ["test_lanes", "test_bench"]),
    ("resilience", "Resilience and self-protection",
     "A daemon or host restart, a thermal event, a bad database or a full disk never loses or corrupts a job "
     "silently.",
     ["test_resilience", "test_self_protection", "test_host_safety", "test_housekeeping", "test_upgrade",
      "test_chaos_faults", "test_hardening", "test_thermal_fixes", "test_security_storage",
      "test_v07_reliability", "test_v08_reliability"]),
    ("agents", "Agent safety and ergonomics",
     "One agent cannot starve or cancel another, retries are safe, and every refusal says what to do next. An "
     "older daemon is refused before anything is queued.",
     ["test_agent_safety", "test_ergonomics", "test_compat", "test_queue", "test_usage_features", "test_amend",
      "test_audit_reason",       "test_v09_agent_ergonomics", "test_v10_disk_hygiene", "test_v11_reliability",
      "test_v12_overnight", "test_v13_zero_waste", "test_v14_mvp_ready",
      "test_v15_waste_stop", "test_v16_production", "test_v17_post_run", "test_v18_run_lessons",
      "test_v19_run_lessons", "test_v20_host_disk", "test_v21_endemic", "test_v22_queue_lessons",
      "test_v23_reliability", "test_v24_reliability"]),
    ("ops", "Deploy, documentation and the harness",
     "A deploy is verified and reversible, the documentation lists every command and flag, and the test sandbox "
     "never touches the real machine.",
     ["test_deploy", "test_deploy_hardening", "test_docs", "test_harness", "test_phases", "test_real_db",
      "test_watchdog_fsm", "test_watchdog_chart", "test_watchdog_systemd"]),
    ("people", "Hold, free/busy and notifications",
     "A person holding the box is always honoured, busy and free are reported exactly, and what needs attention "
     "is surfaced without noise.",
     ["test_hold_stopall", "test_free_busy", "test_notify"]),
    ("evidence", "Stage timers, reports and provenance",
     "A result carries what produced it: stage times and power, code and data identity, and a wrong or partial "
     "dataset marks a bench invalid.",
     ["test_stages", "test_report", "test_provenance"]),
    ("environments", "Workspaces, stacks and several machines",
     "A job gets the exact commit and packages it asked for, a compose stack is torn down only by the one that "
     "started it and only when nobody else uses it, and a token never leaves its file.",
     ["test_workspace", "test_stacks", "test_targets", "test_sessions", "test_held_sessions", "test_capture",
      "test_v07_features"]),
    ("capacity", "Models, usage, progress and reservations",
     "What fits is decided by the rule that admits it, energy is never invented, and a reservation never lets a "
     "second agent in.",
     ["test_models", "test_usage", "test_progress", "test_reservations", "test_orphans", "test_stack_gpu",
      "test_ollama_discovery", "test_stack_ollama_routing"]),
    ("early", "Preflight and failure triage",
     "A job that cannot run is refused with the reason before it queues, and a failure names its cause only when "
     "the log makes it plain.",
     ["test_preflight", "test_preflight_shell", "test_agent_failures"]),
    ("soak", "Chaos and soak",
     "Seeded random dependency graphs and many agents at once finish with every job accounted for.",
     ["test_chaos_soak"]),
]


def modules_of(key: str) -> list[str]:
    """The modules of every phase whose key or title contains the text."""
    key = key.lower()
    found = []
    for short, title, _, modules in PHASES:
        if key == short or key in title.lower():
            found += modules
    return found


def phase_of(module: str):
    for phase in PHASES:
        if module in phase[3]:
            return phase
    return None
