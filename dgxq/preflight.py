"""Checks a job could not pass, made when it is submitted instead of after the queue wait.

A typo in a command or a path that exists only on a laptop costs nothing to find now and an hour to find once the job
reaches the front of the queue. Everything here is read-only and quick; it never starts anything and never contacts a
remote repository. A check that cannot be answered (an Ollama that is down) reports no problem rather than a false one.
"""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

from . import ollama, workspace
from .bench import check_inputs


def check(job: dict) -> list[str]:
    """What is wrong with this validated submission, as sentences a person can act on. Empty means nothing found."""
    problems: list[str] = []
    checkout = job.get("checkout")
    cwd = job.get("cwd")
    env = job.get("env") or {}

    if checkout:
        problems += _checkout(checkout)
    elif cwd and not Path(os.path.expanduser(cwd)).is_dir():
        problems.append(f"--cwd {cwd} does not exist on this machine (a path on your laptop does not exist on the "
                        "Spark; use --checkout so the code is there)")

    if not job.get("session"):
        problems += _command(job.get("argv") or [], env, cwd, checkout, bool(job.get("requirements")))

    inputs = job.get("require_inputs") or []
    if inputs:
        ok, why, _ = check_inputs(inputs)
        if not ok:
            problems.append(why)

    model = job.get("model")
    if model:
        problems += _model(model, job.get("ollama_url"))

    stack = job.get("stack")
    if stack and not checkout:
        file = Path(os.path.expanduser(stack["file"]))
        file = file if file.is_absolute() else Path(os.path.expanduser(cwd or ".")) / file
        if not file.is_file():
            problems.append(f"the compose file {stack['file']} does not exist")
    return problems


def _command(argv, env, cwd, checkout, has_requirements) -> list[str]:
    if not argv:
        return []
    name = argv[0]
    path = env.get("PATH") or os.environ.get("PATH", "")
    if env.get("VIRTUAL_ENV"):
        path = f"{env['VIRTUAL_ENV']}/bin:{path}"
    if "/" in name:
        if checkout and not Path(name).is_absolute():
            return []  # inside a checkout that does not exist yet
        target = Path(os.path.expanduser(name))
        if not target.is_absolute() and cwd:
            target = Path(os.path.expanduser(cwd)) / target
        if not target.exists():
            return [f"the command {name} does not exist"]
        if not os.access(target, os.X_OK):
            return [f"the command {name} is not executable"]
        return []
    if shutil.which(name, path=path):
        return []
    if checkout and has_requirements:
        return []  # a console script from the virtualenv that is built when the job starts
    return [f"the command {name!r} is not on PATH on this machine"
            + (" (a PATH from your laptop does not exist here; use --checkout --requirements)" if env.get("PATH")
               else "")]


def _model(model, url) -> list[str]:
    reachable, found = False, False
    for endpoint in ollama.endpoints(url):
        installed = ollama.available(endpoint)
        if installed is None:
            continue
        reachable = True
        if any(ollama._same(name, model) for name in installed):
            found = True
            break
    if reachable and not found:
        return [f"the model {model} is not installed on any Ollama endpoint (`dgxq pull {model}` installs it)"]
    return []


def _checkout(checkout) -> list[str]:
    repo = os.path.expanduser(checkout["repo"])
    if "://" in repo or ":" in repo.split("/", 1)[0]:
        return []  # a remote repository: not contacted at submit time
    if not Path(repo).is_dir():
        return [f"the repository {checkout['repo']} does not exist on this machine"]
    if checkout.get("pr") is not None:
        return []  # pull request refs only exist on the remote
    try:
        out = subprocess.run(["git", "-C", repo, "rev-parse", "--verify", "--quiet", f"{checkout['ref']}^{{commit}}"],
                             capture_output=True, text=True, timeout=10, env=workspace.clean_env())
    except (OSError, subprocess.SubprocessError):
        return []
    if out.returncode != 0:
        return [f"{checkout['ref']!r} is not a commit, branch or tag in {checkout['repo']}"]
    return []
