"""`--checkout-local [DIR]`: send this machine's commit, and any uncommitted changes, to the daemon, so a job runs on
code that is not pushed anywhere.

The upload is a git bundle of HEAD (its history, so the daemon can check out the same commit) and, when the tree is
dirty, a binary `git diff HEAD` patch. Both travel with the submit and are checked by sha256 on the daemon. Untracked
files are not part of the patch: they are counted and reported, so nothing is silently left out of a result.
"""

from __future__ import annotations

import hashlib
import os
import re
import shutil
import subprocess
import tempfile

from .client import die, EX_USAGE
from .. import staging

NAME_CLEAN = re.compile(r"[^A-Za-z0-9._-]+")


def _git(cwd: str, *args: str, binary: bool = False):
    try:
        out = subprocess.run(["git", "-C", cwd, *args], capture_output=True, timeout=600)
    except (OSError, subprocess.SubprocessError) as exc:
        die(f"--checkout-local: cannot run git: {exc}", EX_USAGE)
    if out.returncode != 0:
        msg = out.stderr.decode("utf-8", errors="replace").strip()[-300:]
        die(f"--checkout-local: git {' '.join(args[:2])} failed in {cwd}: {msg}", EX_USAGE)
    return out.stdout if binary else out.stdout.decode("utf-8", errors="replace").strip()


def _shallow_snapshot_bundle(top: str, sha: str, workdir: str, bundle_path: str) -> tuple[bytes, str]:
    """Create a single-commit root bundle containing the exact tree of HEAD (no parent history).

    Used when a repo's full git history exceeds DGXQ_STAGE_MAX_MB so large repos still sync cleanly
    with --checkout-local while recording the original commit SHA in checkout.local.base_sha."""
    shallow_dir = os.path.join(workdir, "shallow")
    _git(workdir, "clone", "--no-hardlinks", "--depth=1", f"file://{top}", shallow_dir)
    env = {
        **os.environ,
        "GIT_AUTHOR_NAME": "dgxq",
        "GIT_AUTHOR_EMAIL": "dgxq@local",
        "GIT_COMMITTER_NAME": "dgxq",
        "GIT_COMMITTER_EMAIL": "dgxq@local",
    }
    try:
        out = subprocess.run(
            ["git", "-C", shallow_dir, "commit-tree", "HEAD^{tree}", "-m", f"dgxq shallow snapshot of {sha}"],
            capture_output=True, text=True, timeout=120, env=env,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        die(f"--checkout-local: cannot create shallow snapshot: {exc}", EX_USAGE)
    if out.returncode != 0:
        die(f"--checkout-local: git commit-tree failed: {out.stderr.strip()[-300:]}", EX_USAGE)
    snap_sha = out.stdout.strip()
    _git(shallow_dir, "update-ref", "--no-deref", "HEAD", snap_sha)
    _git(shallow_dir, "bundle", "create", bundle_path, "HEAD")
    with open(bundle_path, "rb") as handle:
        return handle.read(), snap_sha


def build(repo_dir: str | None, allow_dirty: bool, max_bytes: int | None = None) -> tuple[dict, list[dict], dict]:
    """(checkout record for the submit, files to upload, a summary for the person who ran it)."""
    start = os.path.abspath(os.path.expanduser(repo_dir or "."))
    top = _git(start, "rev-parse", "--show-toplevel")
    sha = _git(top, "rev-parse", "--verify", "HEAD^{commit}")
    name = NAME_CLEAN.sub("-", os.path.basename(top)).strip("-.")[:64] or "repo"
    limit = staging.limit_bytes() if max_bytes is None else max_bytes
    shallow = False
    bundle_ref = sha
    workdir = tempfile.mkdtemp(prefix="dgxq-local-")
    try:
        bundle_path = os.path.join(workdir, "checkout.bundle")
        _git(top, "bundle", "create", bundle_path, "HEAD")
        with open(bundle_path, "rb") as handle:
            bundle = handle.read()
        patch = _git(top, "diff", "--binary", "HEAD", binary=True)
        untracked = [p for p in _git(top, "ls-files", "--others", "--exclude-standard").splitlines() if p]
        if len(bundle) + len(patch) > limit:
            # Full history is larger than the staging cap: retry with a single-commit tree snapshot.
            shallow_bundle_path = os.path.join(workdir, "shallow.bundle")
            bundle, bundle_ref = _shallow_snapshot_bundle(top, sha, workdir, shallow_bundle_path)
            shallow = True
    finally:
        shutil.rmtree(workdir, ignore_errors=True)
    if len(bundle) + len(patch) > limit:
        die(f"--checkout-local: the commit's bundle is {len(bundle) // 1024} KB and the changes "
            f"{len(patch) // 1024} KB, more than the daemon takes ({limit // (1024 * 1024)} MB). Push the commit and use "
            "--checkout REPO@SHA instead.", EX_USAGE)
    checkout = {
        "repo": f"local:{name}", "ref": bundle_ref, "pr": None,
        "local": {"base_sha": sha, "bundle_sha256": hashlib.sha256(bundle).hexdigest(),
                  "patch_sha256": hashlib.sha256(patch).hexdigest() if patch else None,
                  "patch_bytes": len(patch), "allow_dirty": bool(allow_dirty), "shallow": shallow},
    }
    files = [{"name": staging.CHECKOUT_BUNDLE, "data": bundle, "mode": ""}]
    if patch:
        files.append({"name": staging.CHECKOUT_PATCH, "data": patch, "mode": ""})
    summary = {"top": top, "name": name, "sha": sha, "dirty": bool(patch), "untracked": untracked,
               "patch_bytes": len(patch), "shallow": shallow}
    return checkout, files, summary
