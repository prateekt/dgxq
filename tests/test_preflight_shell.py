"""Shell scripts are read the way bash reads them: quotes, heredocs, substitutions, subshells and case clauses are
handled, and an empty command is refused at submit time."""

from __future__ import annotations

import shutil
import tempfile
import textwrap
import unittest
from pathlib import Path

from dgxq import preflight


class ShellCommandsTest(unittest.TestCase):
    def commands(self, script):
        return sorted(preflight.shell_commands(script)[0])

    def test_heredoc_body_is_text_even_with_pipes_and_semicolons(self):
        self.assertEqual(self.commands("cat <<EOF\nfoo | zzq_body; bar\nEOF\necho ok"), ["cat", "echo"])
        self.assertEqual(self.commands("cat <<-'X'\n\tzzq_tab | y\n\tX\necho ok"), ["cat", "echo"])

    def test_a_command_on_a_later_line_is_read(self):
        self.assertIn("zzq_line2", self.commands("set -e\nzzq_line2 --x"))

    def test_command_substitutions_are_commands(self):
        self.assertEqual(self.commands('echo "$(zzq_sub a)" && x=$(zzq_sub2)'), ["echo", "zzq_sub", "zzq_sub2"])
        self.assertIn("zzq_bt", self.commands("echo `zzq_bt`"))

    def test_quoted_separators_and_single_quoted_substitutions_are_text(self):
        self.assertEqual(self.commands('echo "a; zzq_quoted_not_cmd"'), ["echo"])
        self.assertEqual(self.commands("echo '$(zzq_lit)'"), ["echo"])

    def test_subshells_redirections_arithmetic_and_loops(self):
        self.assertEqual(self.commands("(cd /tmp && zzq_in_sub)"), ["cd", "zzq_in_sub"])
        self.assertEqual(self.commands("echo hi > zzq_target_file 2>&1"), ["echo"])
        self.assertEqual(self.commands("echo $((1+2)); (( i++ ))"), ["echo"])
        self.assertEqual(self.commands("for f in zzq_a zzq_b; do echo $f; done"), ["echo"])

    def test_case_patterns_are_not_commands_but_clause_bodies_are(self):
        script = 'case "$1" in\n  start) zzq_start_run ;;\n  stop|halt) zzq_stop_run ;;\nesac'
        self.assertEqual(self.commands(script), ["zzq_start_run", "zzq_stop_run"])

    def test_a_dynamic_or_path_command_is_not_checked(self):
        self.assertEqual(self.commands('$CMD arg; ./run.sh; echo'), ["echo"])

    def test_defined_functions_are_reported(self):
        _, functions = preflight.shell_commands("helper(){ echo hi; }\nfunction other { :; }")
        self.assertTrue({"helper", "other"} <= functions)


class ShellCheckTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="dgxq-shell-")
        self.addCleanup(shutil.rmtree, self.tmp, True)

    def job(self, argv):
        return preflight.check({"argv": argv, "cwd": self.tmp, "env": {}})

    def test_a_missing_program_on_a_later_line_is_refused(self):
        problems = self.job(["bash", "-c", "set -e\nzzq_missing_later --go"])
        self.assertTrue(any("zzq_missing_later" in p for p in problems), problems)

    def test_a_missing_program_in_a_substitution_is_refused(self):
        problems = self.job(["bash", "-c", 'echo "$(zzq_missing_sub)"'])
        self.assertTrue(any("zzq_missing_sub" in p for p in problems), problems)

    def test_a_heredoc_with_a_pipe_is_not_a_false_refusal(self):
        script = textwrap.dedent("""\
            cat <<EOF | tr a-z A-Z
            zzq_not_a_command | zzq_also_not
            EOF
            """)
        self.assertEqual(self.job(["bash", "-c", script]), [])

    def test_an_empty_shell_command_is_refused(self):
        for script in ("", "   ", "# nothing to do\n"):
            (problem,) = self.job(["sh", "-c", script])
            self.assertIn("empty", problem)

    def test_an_empty_program_name_is_refused(self):
        (problem,) = preflight.check({"argv": [""], "cwd": self.tmp, "env": {}})
        self.assertIn("empty", problem)


if __name__ == "__main__":
    unittest.main()
