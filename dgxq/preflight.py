"""Checks a job could not pass, made when it is submitted instead of after the queue wait.

A typo in a command or a path that exists only on a laptop costs nothing to find now and an hour to find once the job
reaches the front of the queue. Everything here is read-only and quick; it never starts the job and never contacts a
remote repository. A check that cannot be answered (an Ollama that is down, a shell that cannot be asked) reports no
problem rather than a false one: a refused job must be a real problem, so the checks stay conservative.
"""

from __future__ import annotations

import ast
import os
import re
import shlex
import shutil
import subprocess
from pathlib import Path

from . import ollama, workspace
from .bench import check_inputs

_SEGMENT = re.compile(r"&&|\|\||;|\|")  # newlines are not split on: heredoc bodies are not commands
_ASSIGN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*=")
_PLAIN_NAME = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_.+-]*$")
_FUNCTION = re.compile(r"([A-Za-z_][A-Za-z0-9_]*)\s*\(\)\s*\{")
_PYTHON = re.compile(r"^python[0-9.]*$")
_SHELL = re.compile(r"^(ba|z|k)?sh$")
_shell_words: set[str] | None = None

# Runs under the job's own interpreter: prints the top-level modules that cannot be found, and nothing else.
_IMPORT_PROBE = (
    "import importlib.util, sys\n"
    "sys.path.insert(0, sys.argv[1])\n"
    "for name in sys.argv[2:]:\n"
    "    try:\n"
    "        ok = importlib.util.find_spec(name) is not None\n"
    "    except Exception:\n"
    "        ok = False\n"
    "    if not ok:\n"
    "        print(name)\n"
)


def check(job: dict) -> list[str]:
    """What is wrong with this validated submission, as sentences a person can act on. Empty means nothing found."""
    problems: list[str] = []
    checkout = job.get("checkout")
    cwd = job.get("cwd")
    env = job.get("env") or {}

    if checkout:
        problems += _checkout(checkout)
    elif cwd and not Path(os.path.expanduser(cwd)).is_dir():
        laptop = cwd.startswith(("/Users/", "C:", "c:\\"))
        hint = ("a path on your laptop does not exist on the Spark" if laptop else "it is not on this machine")
        problems.append(f"--cwd {cwd} does not exist on this machine ({hint}; use --checkout so the code is there)")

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
    elif shutil.which(name, path=path) is None:
        if checkout and has_requirements:
            return []  # a console script from the virtualenv that is built when the job starts
        return [f"the command {name!r} is not on PATH on this machine"
                + (" (a PATH from your laptop does not exist here; use --checkout --requirements)"
                   if env.get("PATH") else "")]
    if checkout:
        return []  # the job's own files are not on this machine until the checkout is made
    return _contents(argv, cwd, path, has_requirements)


def _contents(argv, cwd, path, has_requirements) -> list[str]:
    """Checks on what the command will read: a shell string, a shell script, or a Python script."""
    name = os.path.basename(argv[0])
    base_dir = Path(os.path.expanduser(cwd or "."))
    if _SHELL.match(name) and len(argv) == 3 and argv[1] in ("-c", "-lc"):
        return _shell_string(argv[2], path, has_requirements)
    if _SHELL.match(name) and len(argv) >= 2 and argv[1].endswith(".sh"):
        script = _resolve(argv[1], base_dir)
        if not script.is_file():
            return [f"the script {argv[1]} does not exist in {base_dir}"]
        done = subprocess.run(["bash", "-n", str(script)], capture_output=True, text=True, timeout=30)
        return [] if done.returncode == 0 else [f"{argv[1]} has a shell syntax error: {done.stderr.strip()[-300:]}"]
    if _PYTHON.match(name) and len(argv) >= 2 and argv[1].endswith(".py"):
        return _python_script(argv, base_dir, path, has_requirements)
    return []


def _python_script(argv, base_dir, path, has_requirements) -> list[str]:
    script = _resolve(argv[1], base_dir)
    if not script.is_file():
        return [f"the script {argv[1]} does not exist in {base_dir}"]
    try:
        tree = ast.parse(script.read_bytes(), filename=str(script))
    except SyntaxError as exc:
        return [f"{argv[1]} has a syntax error at line {exc.lineno}: {exc.msg}"]
    if has_requirements:
        return []  # its packages come from the requirements file, which is read when the job starts
    # Only top-level imports: an import inside try/except ImportError is optional and must not refuse the job.
    names = set()
    for node in tree.body:
        if isinstance(node, ast.Import):
            names |= {alias.name.split(".")[0] for alias in node.names}
        elif isinstance(node, ast.ImportFrom) and not node.level and node.module:
            names.add(node.module.split(".")[0])
    names = {n for n in names if not ((script.parent / f"{n}.py").exists() or (script.parent / n).is_dir())}
    interpreter = argv[0] if "/" in argv[0] else shutil.which(argv[0], path=path)
    if not names or not interpreter:
        return []
    env = dict(os.environ, PATH=path)
    try:
        probe = subprocess.run([interpreter, "-c", _IMPORT_PROBE, str(script.parent), *sorted(names)],
                               capture_output=True, text=True, timeout=30, env=env)
    except (OSError, subprocess.SubprocessError):
        return []
    missing = sorted(probe.stdout.split())
    if probe.returncode != 0 or not missing:
        return []
    return [f"{argv[1]} imports {', '.join(missing)}, which this job's Python does not have (install it on the "
            "Spark, or submit with --checkout --requirements)"]


def _shell_string(script, path, has_requirements) -> list[str]:
    try:
        syntax = subprocess.run(["bash", "-n", "-c", script], capture_output=True, text=True, timeout=30)
    except (OSError, subprocess.SubprocessError):
        return []
    if syntax.returncode != 0:
        return [f"the shell command has a syntax error: {syntax.stderr.strip()[-300:]}"]
    if has_requirements:
        return []
    known = _builtins()
    functions = set(_FUNCTION.findall(script))
    problems, seen = [], set()
    for segment in _SEGMENT.split(script):
        try:
            words = shlex.split(segment, comments=True)
        except ValueError:
            continue
        while words and _ASSIGN.match(words[0]):
            words.pop(0)
        if not words:
            continue
        word = words[0]
        if not _PLAIN_NAME.match(word) or word in known or word in functions or word in seen:
            continue
        seen.add(word)
        if shutil.which(word, path=path) is None:
            problems.append(f"the command {word!r} is used by the job but is not on PATH on this machine")
    return problems


def _builtins() -> set[str]:
    """Shell builtins and keywords of the local bash: words that are never a program on PATH."""
    global _shell_words
    if _shell_words is None:
        try:
            out = subprocess.run(["bash", "-c", "compgen -b; compgen -k"], capture_output=True, text=True,
                                 timeout=10).stdout
        except (OSError, subprocess.SubprocessError):
            out = ""
        _shell_words = set(out.split()) | {"[", "[[", "test"}
    return _shell_words


def _resolve(arg, base_dir: Path) -> Path:
    path = Path(os.path.expanduser(arg))
    return path if path.is_absolute() else base_dir / path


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


def bench_gate(job: dict) -> str | None:
    """A bench must name its code. Unlike the other checks this always runs, with or without --check: a bench in a
    dirty or unknown tree produces a number nobody can reproduce. Returns the sentence that refuses it, or None."""
    if job.get("kind") != "bench" or job.get("checkout"):
        return None  # a managed checkout is clean by construction and records its sha
    cwd = job.get("cwd")
    if not cwd:
        return ("a bench needs a git checkout to name its code: give --cwd a repository, or --checkout REPO@REF "
                "so the run is in a clean copy of one commit")
    from . import provenance  # local import: provenance pulls in the docker and sysinfo probes
    state = provenance.git_state(os.path.expanduser(cwd))
    if state is None:
        return f"a bench needs a git repository at --cwd, and {cwd} is not one; use --checkout REPO@REF"
    if state["dirty"] or state["untracked"]:
        files = ", ".join((state["dirty_files"] or [])[:5]) or f"{state['untracked']} untracked file(s)"
        return (f"a bench needs a clean tree and {cwd} has uncommitted or untracked changes ({files}); "
                "commit them, or use --checkout REPO@REF so the run is in a clean copy")
    return None


# -- advice -----------------------------------------------------------------
# Notes are not refusals. They tell an agent, when it submits, what dgxq will do to the containers its job starts,
# so it designs the job around that: extract what it needs inside the job, or hold a session until it is done.

_STARTS_CONTAINERS = re.compile(
    r"\bdocker[ -]compose\b[^\n;&|]*\bup\b|\bdocker\s+(?:run|start|restart)\b|\bdocker\s+compose\b[^\n;&|]*\bup\b")
_LONG_SLEEP = re.compile(r"\bsleep\s+(infinity|\d+(?:\.\d+)?\s*[smhd]?)\b")
_SLEEP_UNITS = {"": 1, "s": 1, "m": 60, "h": 3600, "d": 86400}
_TEXT_LIMIT = 200_000
LONG_SLEEP_S = 600.0

NOTE_CONTAINERS = (
    "this job starts containers. dgxq removes every container a job starts when the job ends (their logs are saved "
    "under containers/ in $DGXQ_JOB_DIR, and `--collect CONTAINER:PATH` copies a file out first), so anything else "
    "inside them is gone: have the job copy results to $DGXQ_JOB_DIR or a bind-mounted directory before it exits. "
    "To keep a stack up across several steps, use `dgxq session start --hold --reason TEXT`, run each step "
    "with `dgxq session exec`, extract what you need, then `dgxq session end`.")
NOTE_SLEEP = (
    "this job just waits: a sleep that long holds a queue slot and ends, taking its containers with it, the moment "
    "anyone cancels it or a deploy needs the queue. Use `dgxq session start --hold --reason TEXT` instead: "
    "it is released by you, shows who holds it and why, and records every step with its time and power.")


def _job_text(job: dict) -> str:
    """What the command will run: the shell string, or the shell or Python script it names. Best effort, never raises."""
    argv = job.get("argv") or []
    if not argv:
        return ""
    name = os.path.basename(argv[0])
    try:
        if _SHELL.match(name) and len(argv) == 3 and argv[1] in ("-c", "-lc"):
            return argv[2][:_TEXT_LIMIT]
        base = Path(os.path.expanduser(job.get("cwd") or "."))
        if _SHELL.match(name) and len(argv) >= 2 and argv[1].endswith(".sh"):
            return _resolve(argv[1], base).read_text(encoding="utf-8", errors="replace")[:_TEXT_LIMIT]
        if _PYTHON.match(name) and len(argv) >= 2 and argv[1].endswith(".py"):
            return _resolve(argv[1], base).read_text(encoding="utf-8", errors="replace")[:_TEXT_LIMIT]
    except OSError:
        pass
    return ""


def _sleep_seconds(text: str) -> float:
    longest = 0.0
    for match in _LONG_SLEEP.finditer(text):
        word = match.group(1).replace(" ", "")
        if word == "infinity":
            return float("inf")
        unit = word[-1] if word[-1].isalpha() else ""
        number = float(word[:-1] if unit else word)
        longest = max(longest, number * _SLEEP_UNITS[unit])
    return longest


def advise(job: dict) -> list[str]:
    """Notes for a job that is about to be queued. A session's own steps are not known yet, so it gets none."""
    if job.get("session") or job.get("kind") == "bench":
        return []
    text = _job_text(job)
    if not text:
        return []
    notes = []
    if _sleep_seconds(text) >= LONG_SLEEP_S:
        notes.append(NOTE_SLEEP)
    if _STARTS_CONTAINERS.search(text) and not job.get("stack") and not job.get("collect"):
        notes.append(NOTE_CONTAINERS)
    return notes
