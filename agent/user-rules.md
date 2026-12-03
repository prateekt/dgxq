# Cursor user rule for the DGX queue

Cursor keeps user-level rules in Settings, not in a file, so they cannot be installed by a script. Paste the text
below into **Cursor Settings > Rules > User Rules** once. It covers projects that do not have
`.cursor/rules/dgx-queue.mdc` (install that with `agent/install.sh PROJECT_DIR`).

```text
All work on the DGX Spark (spark-a75c, GB10 GPU, Ollama) goes through the shared job queue, run with the dgxq CLI. Before your first DGX action in a conversation, read ~/.cursor/skills/dgx-queue/SKILL.md (or ~/Desktop/cursor_proj/dgxq/agent/skills/dgx-queue/SKILL.md). Submit GPU, model, and benchmark work with dgxq run -l <label> --cwd <dir on Spark> -- <command>. Use --bench for any power, runtime, RAM, or performance number you will report, and --no-gpu for work that does not use the GPU. Check dgxq status --brief first. Never run ollama, docker compose up, or a GPU python script on the Spark directly, never run verification or kill tests there unless the user says it is time, never stop-all/pause/drain unless asked, and never print or commit credentials. If the dgxq CLI is missing, the daemon is unreachable (exit 69), or it is older than your flags (exit 78), stop and tell the user instead of working around it.
```
