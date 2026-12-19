"""The agent docs are what every Cursor agent will copy commands from. A flag or command that does not exist there
costs a failed run, or worse, a made-up habit. Every `dgxq <command>` and `--flag` in the agent docs must be real."""

import os
import re
import subprocess
import tempfile
import unittest
from pathlib import Path

from dgxq import cli

ROOT = Path(__file__).resolve().parent.parent
DOCS = sorted(ROOT.glob("agent/**/*.md")) + sorted(ROOT.glob("agent/**/*.mdc"))
FENCE = re.compile(r"```[^\n]*\n(.*?)```", re.S)
SPAN = re.compile(r"`([^`\n]+)`")

# Flags in the docs that belong to other tools, not dgxq.
FOREIGN_FLAGS = {"--noconftest", "--user", "--no-build", "--ignore-buildable"}  # pytest, systemctl, docker compose


def _all_flags(p) -> set[str]:
    flags = set(p._option_string_actions)
    for action in p._actions:
        if getattr(action, "choices", None) and isinstance(action.choices, dict):
            for child in action.choices.values():
                flags |= _all_flags(child)
    return flags


def parsers():
    top = cli.build_parser()
    subs = next(a for a in top._actions if getattr(a, "choices", None) and isinstance(a.choices, dict))
    return {name: _all_flags(p) for name, p in subs.choices.items()}


def top_level_flags():
    """Options that go before the command, such as --target."""
    return set(cli.build_parser()._option_string_actions)


def snippets(text):
    """Code the reader would copy: fenced blocks (line by line) and inline code spans."""
    out = []
    for block in FENCE.findall(text):
        out += [line.split("#")[0] for line in block.splitlines()]
    out += SPAN.findall(FENCE.sub("", text))
    return out


class AgentDocsTest(unittest.TestCase):
    def test_there_are_docs_to_check(self):
        names = {p.name for p in DOCS}
        self.assertIn("SKILL.md", names)
        self.assertIn("dgx-queue.mdc", names)

    def test_every_dgxq_command_and_flag_in_the_docs_exists(self):
        by_command = parsers()
        every_flag = set().union(*by_command.values()) | top_level_flags()
        problems = []
        for path in DOCS:
            for code in snippets(path.read_text()):
                # Each `dgxq <command>` owns the flags that follow it, up to the next one.
                marks = list(re.finditer(r"\bdgxq\s+([a-z][a-z-]*)", code))
                segments = [(None, code[: marks[0].start()] if marks else code)]
                for n, mark in enumerate(marks):
                    end = marks[n + 1].start() if n + 1 < len(marks) else len(code)
                    segments.append((mark.group(1), code[mark.end():end]))
                for command, text in segments:
                    if command and command not in by_command:
                        problems.append(f"{path.name}: no such command `dgxq {command}` in `{code.strip()[:80]}`")
                        continue
                    allowed = by_command[command] if command else every_flag
                    for flag in re.findall(r"(?<![\w-])(--[a-z][a-z-]*)", text):
                        if flag not in allowed and flag not in FOREIGN_FLAGS:
                            where = f"`dgxq {command}`" if command else "any dgxq command"
                            problems.append(f"{path.name}: {where} has no {flag} (in `{code.strip()[:80]}`)")
        self.assertEqual(problems, [])

    def test_the_skill_documents_every_command_and_every_submit_flag(self):
        text = (ROOT / "agent/skills/dgx-queue/SKILL.md").read_text()
        by_command = parsers()
        # serve is the systemd entry point; ack-boot, pause, drain, resume and owner are operator controls the
        # skill names only to forbid or point at them.
        skipped = {"serve", "owner", "resume"}
        missing = [c for c in by_command if c not in skipped and f"dgxq {c}" not in text and f"`{c}`" not in text
                   and not re.search(rf"\b{c}\b", text)]
        self.assertEqual(missing, [], "commands the skill never mentions")
        submit_flags = by_command["submit"] - {"-h", "--help"}
        long_flags = {f for f in submit_flags if f.startswith("--")}
        undocumented = sorted(f for f in long_flags if f not in text)
        self.assertEqual(undocumented, [], "submit flags the skill never mentions")


class AgentRuleTest(unittest.TestCase):
    def test_the_rule_is_always_applied_and_points_agents_at_the_skill(self):
        text = (ROOT / "agent/rules/dgx-queue.mdc").read_text()
        front = text.split("---")[1]
        self.assertIn("alwaysApply: true", front)
        self.assertIn("~/.cursor/skills/dgx-queue/SKILL.md", text)
        self.assertIn("dgxq run", text)
        self.assertIn("Never", text)

    def test_the_power_rule_defers_to_the_queue_rule_and_handles_an_old_daemon(self):
        text = (ROOT / "agent/rules/local-power-benchmarks.mdc").read_text()
        self.assertIn("--bench", text)
        self.assertIn("exits 78", text)
        self.assertIn("dgx-queue", text)


class InstallScriptTest(unittest.TestCase):
    def run_install(self, skills, *args):
        env = dict(os.environ, CURSOR_SKILLS_DIR=skills)
        return subprocess.run([str(ROOT / "agent/install.sh"), *args], env=env, capture_output=True, text=True)

    def test_install_then_check_then_detect_drift(self):
        with tempfile.TemporaryDirectory() as tmp:
            skills, project = os.path.join(tmp, "skills"), os.path.join(tmp, "proj")
            os.mkdir(project)
            done = self.run_install(skills, project)
            self.assertEqual(done.returncode, 0, done.stderr)
            installed = Path(skills, "dgx-queue", "SKILL.md")
            self.assertEqual(installed.read_text(), (ROOT / "agent/skills/dgx-queue/SKILL.md").read_text())
            self.assertTrue(Path(project, ".cursor/rules/dgx-queue.mdc").exists())
            self.assertTrue(Path(project, ".cursor/rules/pr-presentation.mdc").exists())
            self.assertEqual(self.run_install(skills, "--check", project).returncode, 0)
            installed.write_text("old docs")
            drift = self.run_install(skills, "--check", project)
            self.assertEqual(drift.returncode, 1)
            self.assertIn("STALE", drift.stdout)
            self.assertEqual(installed.read_text(), "old docs", "--check must change nothing")


if __name__ == "__main__":
    unittest.main()
