# Contributing to dgxq

Thanks for helping. This project is a shared GPU queue: small, careful changes beat large vague ones.

## Setup

You need Python 3.9+ on the Mac. No extra pip packages for the core library.

```bash
cd ~/Desktop/cursor_proj/dgxq
python3 tests/run_all.py --no-retry
```

## Docs

| Audience | Where |
|----------|--------|
| New humans | [README.md](README.md) + [docs/](docs/) |
| Cursor agents | [agent/skills/dgx-queue/SKILL.md](agent/skills/dgx-queue/SKILL.md) |
| Releases | [CHANGELOG.md](CHANGELOG.md) |

Rules for docs:

1. Write for a college freshman: short sentences, define jargon once.
2. Show a working command before edge cases.
3. Prefer Mermaid (editable) plus a PNG in `docs/images/` for big ideas.
4. Do **not** invent CLI flags or commands. `tests/test_docs.py` checks the agent skill against the real parser.
5. After changing the skill, sync the installed copy:

```bash
cp agent/skills/dgx-queue/SKILL.md ~/.cursor/skills/dgx-queue/SKILL.md
# or: agent/install.sh --check <project>  then reinstall if stale
```

## Code changes

- Keep the public CLI stable unless the CHANGELOG says otherwise.
- Prefer tests that use the sandbox harness (`tests/support/`), not the real GPU.
- Deploy to the Spark only with `deploy/push.sh` from a clean tree.

## Pull requests

A good PR description teaches something:

- what changed for readers or users
- a short **Learn by doing** recipe (copy-paste commands)
- links into `docs/` when you touched docs
- a test plan (`test_docs` + `tests/run_all.py --no-retry`)

## Secrets

Never commit tokens, `dgx_creds`, or API keys. Never paste them into PR text.
