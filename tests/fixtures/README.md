`queue-v1.sqlite` is a queue database written by the first dgxq release (commit `ff845aa`, `PRAGMA user_version` 0).
It was built by driving that release's `Store` with six synthetic jobs: done (with power metrics), failed, cancelled,
lost, one still `running` with a dead pid (what a restart leaves behind), and one `queued`. It holds no real job data.
`tests/test_upgrade.py` opens it with the current code. The name avoids `*.db`, which `.gitignore` excludes.
