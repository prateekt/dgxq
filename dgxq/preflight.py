"""Checks a job could not pass, made when it is submitted instead of after the queue wait.

A typo in a command or a path that exists only on a laptop costs nothing to find now and an hour to find once the job
reaches the front of the queue. Everything here is read-only and quick; it never starts the job and never contacts a
remote repository. A check that cannot be answered (an Ollama that is down, a shell that cannot be asked) reports no
problem rather than a false one: a refused job must be a real problem, so the checks stay conservative.
"""

from __future__ import annotations

import ast
import json
import os
import re
import shutil
import subprocess
from pathlib import Path

from . import ollama, workspace
from .bench import check_inputs

_ASSIGN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*=")
# A program name has a letter or underscore: a bare number such as 1 or 1+2 (arithmetic) is never a command.
_PLAIN_NAME = re.compile(r"^(?=.*[A-Za-z_])[A-Za-z0-9_][A-Za-z0-9_.+-]*$")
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

    problems += manifest_problems(job.get("require_manifest"), cwd, checkout)

    model = job.get("model")
    if model:
        problems += _model(model, job.get("ollama_url"))

    stack = job.get("stack")
    if stack and not checkout:
        base = Path(os.path.expanduser(cwd or "."))
        file = Path(os.path.expanduser(stack["file"]))
        file = file if file.is_absolute() else base / file
        if not file.is_file():
            problems.append(f"the compose file {stack['file']} does not exist")
        if stack.get("env_file"):
            ef = Path(os.path.expanduser(stack["env_file"]))
            ef = ef if ef.is_absolute() else base / ef
            if not ef.is_file():
                problems.append(f"the stack env file {stack['env_file']} does not exist")
    return problems


def manifest_files(data: dict) -> list[str]:
    """Relative paths a bom-eval manifest will read. Fixture sets carry no files. Raises ValueError on a bad shape."""
    sets = data.get("sets") if isinstance(data, dict) else None
    if not isinstance(sets, list):
        raise ValueError("it has no sets list")
    paths = []
    for entry in sets:
        if not isinstance(entry, dict) or entry.get("source") == "fixture":
            continue
        for item in entry.get("files") or []:
            path = item.get("path") if isinstance(item, dict) else None
            if not isinstance(path, str) or not path:
                raise ValueError("a file entry needs a path")
            paths.append(path)
    return paths


def manifest_problems(spec, cwd, checkout=None) -> list[str]:
    """Sentences naming manifest files that are not under the data root. Empty when the manifest is fine, or when a
    checkout will create a relative manifest only once the job starts."""
    if not spec:
        return []
    manifest = str(spec.get("manifest") or "")
    if not manifest:
        return ["--require-manifest needs a manifest path"]
    if checkout and not os.path.isabs(os.path.expanduser(manifest)):
        return []
    path = Path(os.path.expanduser(manifest))
    root = Path(os.path.expanduser(spec.get("root") or cwd or "."))
    base = Path(os.path.expanduser(cwd)) if cwd else None
    if base is not None:
        if not path.is_absolute():
            path = base / path
        if not root.is_absolute():
            root = base / root
    if not path.is_file():
        return [f"manifest {path} does not exist"]
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError):
        return [f"manifest {path} is not JSON"]
    try:
        relative = manifest_files(data)
    except ValueError as exc:
        return [f"manifest {path}: {exc}"]
    missing = []
    for rel in relative:
        parts = Path(rel)
        if parts.is_absolute() or ".." in parts.parts:
            missing.append(f"{rel} (not a relative path under the data root)")
            continue
        if not (root / parts).is_file():
            missing.append(rel)
    if not missing:
        return []
    shown = ", ".join(missing[:20])
    more = f" (+{len(missing) - 20} more)" if len(missing) > 20 else ""
    return [f"manifest files missing under {root}: {shown}{more}"]


def _command(argv, env, cwd, checkout, has_requirements) -> list[str]:
    if not argv:
        return []
    if any("{staged}" in str(a) for a in argv):
        return []  # the files come with the submit and are written to the staging directory when the job starts
    name = argv[0]
    if not str(name).strip():
        return ["the command is empty: it would run nothing (give it a program to run)"]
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
    return _contents(argv, cwd, path, env, has_requirements)


def _contents(argv, cwd, path, env, has_requirements) -> list[str]:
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
        return _python_script(argv, base_dir, path, env, has_requirements)
    return []


def _python_script(argv, base_dir, path, job_env, has_requirements) -> list[str]:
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
    env = dict(os.environ)
    env.update(job_env or {})
    env["PATH"] = path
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


_MODIFIES_PATH = re.compile(
    r"(?:^|[;&\n]\s*)(?:export\s+)?PATH=|(?:^|[;&\n]\s*)(?:source|\.)\s+\S*activate\b|\bconda\s+activate\b"
)


def _shell_string(script, path, has_requirements) -> list[str]:
    if _is_empty_script(script):
        return ["the shell command is empty: it would run nothing (give it a command, or do not pass -c)"]
    try:
        syntax = subprocess.run(["bash", "-n", "-c", script], capture_output=True, text=True, timeout=30)
    except (OSError, subprocess.SubprocessError):
        return []
    if syntax.returncode != 0:
        return [f"the shell command has a syntax error: {syntax.stderr.strip()[-300:]}"]
    if has_requirements or _MODIFIES_PATH.search(script):
        return []  # script modifies PATH or activates a virtualenv at runtime
    known = _builtins()
    commands, defined = shell_commands(script)
    problems, seen = [], set()
    for word in commands:
        if word in known or word in defined or word in seen:
            continue
        seen.add(word)
        if shutil.which(word, path=path) is None:
            problems.append(f"the command {word!r} is used by the job but is not on PATH on this machine")
    return problems


def _is_empty_script(script: str) -> bool:
    """True when a shell string has nothing to run: blank, or only comments."""
    return all(not line.strip() or line.strip().startswith("#") for line in script.splitlines())


# -- reading a shell script --------------------------------------------------
# A scanner that reads a script the way bash does, far enough to find the command word of every simple command.
# Quotes, heredoc bodies, comments, redirections and arithmetic are not commands; command substitutions are, and so
# are commands on later lines and inside subshells. It never executes anything.

_KEYWORDS = frozenset({"if", "then", "else", "elif", "fi", "do", "done", "while", "until", "time", "!", "{", "}",
                       "in", "esac"})
# Lead words whose remaining words are not a command: a loop variable list, a case subject, a test expression.
_NOT_A_COMMAND = frozenset({"for", "select", "case", "esac", "[[", "[", "(("})


def _paren_end(text: str, start: int) -> int:
    """Index just past the parenthesis that closes the one at text[start], honoring quotes and escapes."""
    depth = 0
    mode = "n"
    j, n = start, len(text)
    while j < n:
        ch = text[j]
        if mode == "s":
            if ch == "'":
                mode = "n"
            j += 1
            continue
        if ch == "\\" and j + 1 < n:
            j += 2
            continue
        if mode == "d":
            if ch == '"':
                mode = "n"
            j += 1
            continue
        if ch == "'":
            mode = "s"
        elif ch == '"':
            mode = "d"
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                return j + 1
        j += 1
    return n


_HEREDOC_START = re.compile(r"<<(-?)\s*(['\"\\]?)([A-Za-z0-9_.-]+)\2")


def _substitutions(script: str) -> tuple[str, list[str]]:
    """Pull $(...) and `...` out of the script. Returns the script with each replaced by a dynamic word, and the bodies,
    so each body is read as a script of its own. Single quotes, `#` comments, and heredoc bodies are left untouched."""
    out, bodies = [], []
    i, n, mode = 0, len(script), "n"
    pending_heredocs: list[tuple[str, bool]] = []
    at_word_start = True
    while i < n:
        ch = script[i]
        if mode == "s":
            out.append(ch)
            if ch == "'":
                mode = "n"
            i += 1
            continue
        if ch == "\\" and i + 1 < n:
            out.append(script[i:i + 2])
            i += 2
            at_word_start = False
            continue
        if mode == "n" and ch == "#" and at_word_start:
            end = script.find("\n", i)
            if end == -1:
                out.append(script[i:])
                break
            out.append(script[i:end])
            i = end
            continue
        if ch == "\n":
            out.append(ch)
            i += 1
            at_word_start = True
            if pending_heredocs:
                for delim, strip_tabs in pending_heredocs:
                    while i < n:
                        end = script.find("\n", i)
                        line = script[i:end if end != -1 else n]
                        nxt = end + 1 if end != -1 else n
                        out.append(script[i:nxt])
                        i = nxt
                        if (line.lstrip("\t") if strip_tabs else line) == delim:
                            break
                pending_heredocs = []
            continue
        if mode == "n" and ch == "<" and script.startswith("<<", i) and not script.startswith("<<<", i):
            m = _HEREDOC_START.match(script, i)
            if m:
                pending_heredocs.append((m.group(3), m.group(1) == "-"))
                out.append(m.group(0))
                i = m.end()
                at_word_start = False
                continue
        if ch == "'" and mode == "n":
            mode = "s"
            at_word_start = False
        elif ch == '"':
            mode = "d" if mode == "n" else "n"
            at_word_start = False
        elif ch == "$" and script.startswith("$(", i) and not script.startswith("$((", i):
            end = _paren_end(script, i + 1)
            bodies.append(script[i + 2:end - 1] if end <= n and script[end - 1] == ")" else script[i + 2:])
            out.append("$SUBST")
            i = end
            at_word_start = False
            continue
        elif ch == "`":
            close = script.find("`", i + 1)
            if close != -1:
                bodies.append(script[i + 1:close])
                out.append("$SUBST")
                i = close + 1
                at_word_start = False
                continue
        else:
            at_word_start = ch in " \t\r;&|()"
        out.append(ch)
        i += 1
    return "".join(out), bodies


class _ShellScan:
    """One pass over a script with quotes, heredocs, comments, redirections and subshell parentheses understood."""

    def __init__(self, text: str):
        self.s, self.n, self.i = text, len(text), 0
        self.mode = "n"  # n: plain, s: single quotes, d: double quotes
        self.word: list[str] = []
        self.in_word = False
        self.dynamic = False
        self.redirect = None  # None, "target" (the next word is a file), "<<" or "<<-" (heredoc delimiter)
        self.segment: list[tuple[str, bool]] = []
        self.heredocs: list[tuple[str, bool]] = []
        self.commands: list[str] = []
        self.functions: set[str] = set()
        self.case_depth = 0  # nesting depth of case ... esac: `pattern)` is not a command
        self.open_parens = 0  # subshell parentheses opened inside a case clause

    def _add(self, ch: str, dynamic: bool = False) -> None:
        self.word.append(ch)
        self.in_word = True
        self.dynamic = self.dynamic or dynamic

    def finish_word(self) -> None:
        if not self.in_word:
            return
        text, dynamic = "".join(self.word), self.dynamic
        self.word, self.in_word, self.dynamic = [], False, False
        if self.redirect is not None:
            kind, self.redirect = self.redirect, None
            if kind in ("<<", "<<-"):
                self.heredocs.append((text, kind == "<<-"))
            return
        if not self.segment:
            if text == "case":
                self.case_depth += 1
            elif text == "esac":
                self.case_depth = max(0, self.case_depth - 1)
        self.segment.append((text, dynamic))

    def _discard_segment(self) -> None:
        """A case pattern such as `start)` or `a|b)`: the words before the ')' are not a command."""
        self.finish_word()
        self.redirect = None
        self.segment = []

    def _pattern_alternative(self) -> bool:
        """At a '|' inside case: is this an alternative in a pattern (a|b)? Looks ahead on the same clause head."""
        j = self.i + 1
        while j < self.n and self.s[j] not in "\n;&":
            if self.s[j] == ")":
                return True
            j += 1
        return False

    def end_segment(self) -> None:
        self.finish_word()
        self.redirect = None
        words, self.segment = self.segment, []
        self._record(words)

    def _record(self, words: list[tuple[str, bool]]) -> None:
        k = 0
        while k < len(words) and (words[k][0] in _KEYWORDS or _ASSIGN.match(words[k][0])):
            k += 1
        if k >= len(words):
            return
        text, dynamic = words[k]
        if text == "function":
            if k + 1 < len(words):
                self.functions.add(words[k + 1][0])
            return
        if dynamic or text in _NOT_A_COMMAND or "/" in text or not _PLAIN_NAME.match(text):
            return
        self.commands.append(text)

    def skip_heredocs(self) -> None:
        pending, self.heredocs = self.heredocs, []
        for delim, strip_tabs in pending:
            while self.i < self.n:
                end = self.s.find("\n", self.i)
                line = self.s[self.i:end if end != -1 else self.n]
                self.i = end + 1 if end != -1 else self.n
                if (line.lstrip("\t") if strip_tabs else line) == delim:
                    break

    def run(self) -> None:
        s = self.s
        while self.i < self.n:
            ch = s[self.i]
            if self.mode == "s":
                if ch == "'":
                    self.mode = "n"
                else:
                    self._add(ch)
                self.i += 1
                continue
            if self.mode == "d":
                if ch == '"':
                    self.mode = "n"
                elif ch == "\\" and self.i + 1 < self.n and s[self.i + 1] in '$`"\\\n':
                    if s[self.i + 1] != "\n":
                        self._add(s[self.i + 1])
                    self.i += 2
                    continue
                elif ch == "$":
                    self._add(ch, dynamic=True)
                else:
                    self._add(ch)
                self.i += 1
                continue
            if ch == "\\":
                if self.i + 1 < self.n and s[self.i + 1] != "\n":
                    self._add(s[self.i + 1])
                self.i += 2
                continue
            if ch == "'":
                self.in_word, self.mode = True, "s"
                self.i += 1
                continue
            if ch == '"':
                self.in_word, self.mode = True, "d"
                self.i += 1
                continue
            if ch in " \t\r":
                self.finish_word()
                self.i += 1
                continue
            if ch == "\n":
                self.end_segment()
                self.i += 1
                if self.heredocs:
                    self.skip_heredocs()
                continue
            if ch == "#" and not self.in_word:
                while self.i < self.n and s[self.i] != "\n":
                    self.i += 1
                continue
            if s.startswith("$((", self.i):
                self.i = _paren_end(s, self.i + 1)
                self._add("$", dynamic=True)
                continue
            if s.startswith("((", self.i) and not self.in_word:
                self.i = _paren_end(s, self.i)  # arithmetic command: (( i++ ))
                self._add("(", dynamic=True)
                continue
            if ch in "<>":
                if s.startswith("<<<", self.i):
                    self.finish_word()
                    self.redirect = "target"
                    self.i += 3
                    continue
                if ch == "<" and s.startswith("<<", self.i):
                    self.finish_word()
                    dash = s.startswith("<<-", self.i)
                    self.redirect = "<<-" if dash else "<<"
                    self.i += 3 if dash else 2
                    continue
                self.finish_word()
                self.redirect = "target"
                self.i += 1
                while self.i < self.n and s[self.i] in ">&|<":
                    self.i += 1
                continue
            if ch == "&" and s.startswith("&>", self.i):
                self.i += 1  # &> is a redirection; the > is handled above
                continue
            if self.case_depth > 0:
                if ch == ")" and self.open_parens == 0:
                    self._discard_segment()
                    self.i += 1
                    continue
                if ch == "|" and self._pattern_alternative():
                    self._discard_segment()
                    self.i += 1
                    continue
                if ch == "(":
                    self.open_parens += 1
                elif ch == ")":
                    self.open_parens -= 1
            if ch in ";&|()`":
                self.end_segment()
                self.i += 1
                continue
            if ch == "$":
                self._add(ch, dynamic=True)
            else:
                self._add(ch)
            self.i += 1


def shell_commands(script: str) -> tuple[list[str], set[str]]:
    """The command words a shell script will run, as written (quotes removed), and the functions it defines. Words
    that expand at run time ($X) are left out, because they cannot be checked here. Includes command substitutions."""
    text, bodies = _substitutions(script)
    scan = _ShellScan(text)
    scan.run()
    scan.end_segment()
    commands = list(scan.commands)
    functions = set(scan.functions) | set(_FUNCTION.findall(script))
    for body in bodies:
        sub_commands, sub_functions = shell_commands(body)
        commands += sub_commands
        functions |= sub_functions
    return commands, functions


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
