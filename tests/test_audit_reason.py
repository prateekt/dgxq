"""Refusals are written to audit.jsonl with their reason, and a credential in that reason is redacted."""

from __future__ import annotations

import unittest

from dgxq import server


class AuditReasonTest(unittest.TestCase):
    def test_a_refusal_keeps_its_reason_on_one_line(self):
        reason = server._audit_reason({"error": "preflight failed: the command 'zzq'  is\nnot on PATH"})
        self.assertEqual(reason, "preflight failed: the command 'zzq' is not on PATH")

    def test_credentials_in_a_reason_are_redacted(self):
        self.assertEqual(server._audit_reason({"error": "bad token=abc123 here"}), "bad token=<redacted> here")
        self.assertEqual(server._audit_reason({"error": "Bearer sekret refused"}), "Bearer <redacted> refused")
        self.assertNotIn("hunter2", server._audit_reason({"error": "password: hunter2"}))

    def test_long_reasons_are_cut(self):
        self.assertEqual(len(server._audit_reason({"error": "x" * 1000})), 300)

    def test_payloads_without_a_reason_give_none(self):
        self.assertIsNone(server._audit_reason({"ok": True}))
        self.assertIsNone(server._audit_reason({"error": ""}))
        self.assertIsNone(server._audit_reason(["not", "a", "dict"]))


if __name__ == "__main__":
    unittest.main()
