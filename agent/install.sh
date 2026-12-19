#!/usr/bin/env bash
# Install the dgxq agent docs for Cursor.
#
#   agent/install.sh                      install the skill for this user (~/.cursor/skills/dgx-queue)
#   agent/install.sh PROJECT_DIR ...      also install the rules into PROJECT_DIR/.cursor/rules
#   agent/install.sh --check [PROJECT_DIR ...]   change nothing; exit 1 if an installed copy differs from the repo
#
# The skill is the full usage guide. The rules make every agent in the project read it before touching the DGX.
# Run this again after the docs change: the installed files are copies, and a stale copy teaches agents old flags.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
skill_src="$here/skills/dgx-queue/SKILL.md"
rule_src="$here/rules/dgx-queue.mdc"
power_rule_src="$here/rules/local-power-benchmarks.mdc"
pr_rule_src="$here/rules/pr-presentation.mdc"
skill_dst="${CURSOR_SKILLS_DIR:-$HOME/.cursor/skills}/dgx-queue/SKILL.md"

check=0
if [ "${1:-}" = "--check" ]; then
  check=1
  shift
fi

stale=0
sync_file() {  # src dst
  if [ "$check" = 1 ]; then
    if cmp -s "$1" "$2"; then
      echo "up to date: $2"
    else
      echo "STALE or missing: $2"
      stale=1
    fi
  else
    mkdir -p "$(dirname "$2")"
    cp "$1" "$2"
    echo "installed: $2"
  fi
}

sync_file "$skill_src" "$skill_dst"
for project in "$@"; do
  sync_file "$rule_src" "$project/.cursor/rules/dgx-queue.mdc"
  if [ -f "$power_rule_src" ]; then
    sync_file "$power_rule_src" "$project/.cursor/rules/local-power-benchmarks.mdc"
  fi
  if [ -f "$pr_rule_src" ]; then
    sync_file "$pr_rule_src" "$project/.cursor/rules/pr-presentation.mdc"
  fi
done

if [ "$check" = 0 ]; then
  echo
  echo "For projects outside the ones above, paste agent/user-rules.md into Cursor Settings > Rules."
fi
exit "$stale"
