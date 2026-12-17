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
import shlex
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
_BAD_STAGED_REF = re.compile(r"\$\{?DGXQ_JOB_DIR\}?/staged\b")
_shell_words: set[str] | None = None

# Runs under the job's own interpreter: prints modules (incl. dotted) that cannot be found.
# argv[1]=cwd, argv[2]=pathsep-joined search dirs, argv[3:]=module names.
_IMPORT_PROBE = (
    "import importlib.util, os, sys\n"
    "cwd = sys.argv[1] or None\n"
    "if cwd:\n"
    "    try:\n"
    "        os.chdir(cwd)\n"
    "    except OSError:\n"
    "        pass\n"
    "for p in reversed(sys.argv[2].split('\\x1f')):\n"
    "    if p and p not in sys.path:\n"
    "        sys.path.insert(0, p)\n"
    "for name in sys.argv[3:]:\n"
    "    try:\n"
    "        ok = importlib.util.find_spec(name) is not None\n"
    "    except Exception:\n"
    "        ok = False\n"
    "    if not ok:\n"
    "        print(name)\n"
)


def _staged_names(job: dict) -> set[str]:
    names: set[str] = set()
    for src in (job.get("_files"), job.get("files"), (job.get("staged") or {}).get("files")):
        if isinstance(src, list):
            for item in src:
                if isinstance(item, dict) and isinstance(item.get("name"), str) and item["name"]:
                    names.add(item["name"])
    return names


_STAGED_REF = re.compile(r"\{staged\}/([^\s'\"`;|&)>]+)")
_MISSING_CMD_HINTS = {
    "rg": " (ripgrep is not installed; use grep -rn)",
    "fd": " (fd is not installed; use find)",
}


def _missing_cmd_hint(cmd: str) -> str:
    return _MISSING_CMD_HINTS.get(os.path.basename(cmd), "")


def _staged_path_problems(job: dict) -> list[str]:
    problems: list[str] = []
    argv = job.get("argv") or []
    joined = " ".join(str(a) for a in argv)
    if _BAD_STAGED_REF.search(joined):
        problems.append("$DGXQ_JOB_DIR/staged does not exist: staged files live in {staged}/ or $DGXQ_STAGED_DIR/")
    names = _staged_names(job)
    # A retry without re-uploaded files copies staged files from retry_of after preflight runs.
    if names or not job.get("retry_of"):
        seen: set[str] = set()
        for a in argv:
            for m in _STAGED_REF.finditer(str(a)):
                rel = m.group(1).rstrip("/")
                if not rel or rel in seen or any(ch in rel for ch in ("$", "*", "?", "[", "{")):
                    continue
                seen.add(rel)
                if rel not in names:
                    if names:
                        have = ", ".join(sorted(names)[:8])
                        problems.append(
                            f"{{staged}}/{rel} was not staged (staged files: {have}; pass --stage {rel})")
                    else:
                        problems.append(
                            f"{{staged}}/{rel} was referenced but no files were staged (pass --script or --stage)")
    return problems


def _bench_stack_problems(job: dict, store=None) -> list[str]:
    """Refuse a bench at submit time when an unmanaged compose stack is already running and nothing will clear it."""
    if job.get("kind") != "bench" or job.get("allow_noisy") or job.get("bench_wait") is not None:
        return []
    if job.get("after_ids") or job.get("after_any_ids"):
        return []  # an earlier dependency may stop the stack before this bench runs
    from . import bench as bench_mod
    own = [(job.get("stack") or {}).get("project")]
    blocking = bench_mod.other_stacks([p for p in own if p])
    if not blocking:
        return []
    if store is not None:
        try:
            active_non_hold = [
                j for j in (*store.running(), *store.queued())
                if not (j.get("session") or {}).get("hold")
            ]
            if active_non_hold or store.hold() is not None:
                return []  # queued/running work or a hold could clear the stack before this bench starts
        except Exception:
            return []
    return [
        f"box not quiet: {'; '.join(blocking)} "
        "(pass --needs-stack if this is the stack under test, or stop it first)"
    ]


def check(job: dict, store=None) -> list[str]:
    """What is wrong with this validated submission, as sentences a person can act on. Empty means nothing found."""
    problems: list[str] = []
    checkout = job.get("checkout")
    cwd = job.get("cwd")
    env = job.get("env") or {}
    has_deps = bool(job.get("after_ids") or job.get("after_any_ids"))
    staged_names = _staged_names(job)

    problems += _staged_path_problems(job)

    if checkout:
        problems += _checkout(checkout)
    elif cwd and not Path(os.path.expanduser(cwd)).is_dir():
        laptop = cwd.startswith(("/Users/", "C:", "c:\\"))
        hint = ("a path on your laptop does not exist on the Spark" if laptop else "it is not on this machine")
        problems.append(f"--cwd {cwd} does not exist on this machine ({hint}; use --checkout so the code is there)")

    if not job.get("session"):
        problems += _command(job.get("argv") or [], env, cwd, checkout, bool(job.get("requirements")),
                             has_deps=has_deps, staged_names=staged_names)

    inputs = job.get("require_inputs") or []
    if inputs:
        ok, why, _ = check_inputs(inputs)
        if not ok:
            problems.append(why)
        for spec in inputs:
            path = str(spec).split(":", 1)[0]
            if Path(path).name.startswith("._"):
                problems.append(
                    f"require-input {path} is an AppleDouble sidecar (._*); use the real document path")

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
        else:
            # Refuse before queueing when images are absent and the job will not build on the GPU lane.
            if not stack.get("build"):
                from . import stacks as stacks_mod
                try:
                    env_path = None
                    if stack.get("env_file"):
                        ef = Path(os.path.expanduser(stack["env_file"]))
                        env_path = str(ef if ef.is_absolute() else base / ef)
                    missing = stacks_mod.missing_images(stack["project"], str(file), env_path)
                    if missing:
                        problems.append(
                            f"stack {stack['project']} needs images not on the box "
                            f"({', '.join(missing[:4])}{'…' if len(missing) > 4 else ''}); "
                            f"run `dgxq stacks build {stack['project']} --file {file}` first "
                            f"(or pass --stack-build)")
                except stacks_mod.StackError as exc:
                    # Compose config failure must refuse (not look like "images OK / empty missing").
                    problems.append(f"stack {stack['project']}: compose config failed: {exc}")
                except Exception as exc:
                    problems.append(f"stack {stack['project']}: could not check images: {exc}")
        if stack.get("env_file"):
            ef = Path(os.path.expanduser(stack["env_file"]))
            ef = ef if ef.is_absolute() else base / ef
            if not ef.is_file():
                problems.append(f"the stack env file {stack['env_file']} does not exist")
            else:
                try:
                    from . import stacks as stacks_mod
                    env_path = str(ef)
                    file = Path(os.path.expanduser(stack["file"]))
                    file = file if file.is_absolute() else base / file
                    if file.is_file():
                        for prob in stacks_mod.host_contract_problems(
                                stack["project"], str(file), env_path):
                            problems.append(prob)
                except Exception as exc:
                    from . import stacks as stacks_mod
                    if isinstance(exc, stacks_mod.StackError):
                        problems.append(str(exc))

    problems += _bench_stack_problems(job, store=store)
    stack = job.get("stack")
    if stack and stack.get("project") and job.get("kind") in ("gpu", "bench") and not stack.get("recreate"):
        try:
            from . import stacks as stacks_mod
            for problem in stacks_mod.ollama_gpu_problems(stack["project"], job.get("ollama_url")):
                problems.append(problem)
        except Exception:
            pass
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


def _command(argv, env, cwd, checkout, has_requirements, has_deps: bool = False, staged_names=()) -> list[str]:
    if not argv:
        return []
    # {staged} paths are written at start — still check the interpreter and non-staged args.
    name = argv[0]
    if not str(name).strip():
        return ["the command is empty: it would run nothing (give it a program to run)"]
    path = env.get("PATH") or os.environ.get("PATH", "")
    if env.get("VIRTUAL_ENV"):
        path = f"{env['VIRTUAL_ENV']}/bin:{path}"
    if "/" in name and "{staged}" not in str(name):
        if checkout and not Path(name).is_absolute():
            return []  # inside a checkout that does not exist yet
        target = Path(os.path.expanduser(name))
        if not target.is_absolute() and cwd:
            target = Path(os.path.expanduser(cwd)) / target
        if not target.exists():
            return [f"the command {name} does not exist"]
        if not os.access(target, os.X_OK):
            return [f"the command {name} is not executable"]
    elif "{staged}" not in str(name) and shutil.which(name, path=path) is None:
        if checkout and has_requirements:
            return []  # a console script from the virtualenv that is built when the job starts
        return [f"the command {name!r} is not on PATH on this machine"
                + _missing_cmd_hint(name)
                + (" (a PATH from your laptop does not exist here; use --checkout --requirements)"
                   if env.get("PATH") else "")]
    if checkout:
        return []  # the job's own files are not on this machine until the checkout is made
    # Staged scripts: check non-staged python/shell args when the path is already local.
    if any("{staged}" in str(a) for a in argv):
        return []  # contents live in staging until start; post-staging preflight re-checks
    return _contents(argv, cwd, path, env, has_requirements, has_deps=has_deps, staged_names=staged_names)


def _contents(argv, cwd, path, env, has_requirements, has_deps: bool = False, staged_names=()) -> list[str]:
    """Checks on what the command will read: a shell string, a shell script, or a Python script."""
    name = os.path.basename(argv[0])
    base_dir = Path(os.path.expanduser(cwd or "."))
    if _SHELL.match(name) and len(argv) == 3 and argv[1] in ("-c", "-lc"):
        return _shell_string(argv[2], path, has_requirements, base_dir=base_dir, job_env=env,
                             has_deps=has_deps, staged_names=staged_names)
    if _SHELL.match(name) and len(argv) >= 2 and argv[1].endswith(".sh"):
        script = _resolve(argv[1], base_dir)
        if not script.is_file():
            return [f"the script {argv[1]} does not exist in {base_dir}"]
        done = subprocess.run(["bash", "-n", str(script)], capture_output=True, text=True, timeout=30)
        return [] if done.returncode == 0 else [f"{argv[1]} has a shell syntax error: {done.stderr.strip()[-300:]}"]
    if _PYTHON.match(name) and len(argv) >= 2:
        interp, script_arg, script_args = _split_python_invocation(argv)
        if script_arg and script_arg.endswith(".py"):
            return _python_script([interp, script_arg, *script_args], base_dir, path, env, has_requirements)
    return []


_PY_VALUE_OPTS = frozenset({"-W", "-X", "--check-hash-based-pycs"})


def _split_python_invocation(argv: list[str]) -> tuple[str, str | None, list[str]]:
    """Split `[python, -u, script.py, --flag, val]` into `(python, script.py, [--flag, val])`.
    Returns `(python, None, [])` for `-c`, `-m`, or interactive invocations."""
    if len(argv) < 2:
        return argv[0], None, []
    i = 1
    while i < len(argv):
        tok = argv[i]
        if tok in ("-c", "-m", "-"):
            return argv[0], None, []
        if tok in _PY_VALUE_OPTS:
            i += 2
            continue
        if tok == "--":
            i += 1
            break
        if tok.startswith("-"):
            i += 1
            continue
        break
    if i < len(argv):
        return argv[0], argv[i], list(argv[i + 1:])
    return argv[0], None, []


def _local_module_file(module: str, search_dirs: list[Path]) -> tuple[Path | None, bool]:
    """Locate a local Python module under `search_dirs`. Returns `(file_path, pkg_found)` where `pkg_found` is True
    when the top-level package exists locally even if the requested submodule file is missing."""
    parts = [p for p in module.split(".") if p]
    if not parts:
        return None, False
    pkg_found = False
    for root in search_dirs:
        top_pkg = root / parts[0]
        top_mod = root / f"{parts[0]}.py"
        if len(parts) == 1:
            if top_mod.is_file():
                return top_mod, True
            if (top_pkg / "__init__.py").is_file():
                return top_pkg / "__init__.py", True
            continue
        if top_pkg.is_dir():
            pkg_found = True
            cand_py = root.joinpath(*parts[:-1], f"{parts[-1]}.py")
            if cand_py.is_file():
                return cand_py, True
            cand_init = root.joinpath(*parts, "__init__.py")
            if cand_init.is_file():
                return cand_init, True
    return None, pkg_found


def _local_dotted_resolves(module: str, search_dirs: list[Path]) -> bool:
    """True when every segment of a package-local import exists under job cwd / PYTHONPATH."""
    path, pkg_found = _local_module_file(module, search_dirs)
    if path is not None:
        return True
    parts = [p for p in module.split(".") if p]
    if not parts:
        return False
    # Single-segment top that exists as a namespace dir without __init__ still counts.
    if len(parts) == 1:
        return any((d / parts[0]).is_dir() or (d / f"{parts[0]}.py").is_file() for d in search_dirs)
    # Top package present but submodule file missing → refuse before GPU claim.
    return False


def _defined_symbols(mod_path: Path) -> set[str] | None:
    """Top-level symbols defined in `mod_path` via read-only AST, or None if the module uses dynamic exports."""
    try:
        tree = ast.parse(mod_path.read_bytes(), filename=str(mod_path))
    except (OSError, SyntaxError):
        return None
    defined: set[str] = set()
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            if node.name == "__getattr__":
                return None  # dynamic attribute resolution (PEP 562)
            defined.add(node.name)
        elif isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name):
                    defined.add(target.id)
                elif isinstance(target, (ast.Tuple, ast.List)):
                    for elt in target.elts:
                        if isinstance(elt, ast.Name):
                            defined.add(elt.id)
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            defined.add(node.target.id)
        elif isinstance(node, ast.Import):
            for alias in node.names:
                defined.add((alias.asname or alias.name.split(".")[0]))
        elif isinstance(node, ast.ImportFrom):
            for alias in node.names:
                if alias.name == "*":
                    return None  # wildcard re-export: cannot judge statically
                defined.add(alias.asname or alias.name)
        elif isinstance(node, (ast.If, ast.Try, ast.With)):
            # Conservative: include names assigned in top-level conditional/try blocks too.
            for sub in ast.walk(node):
                if isinstance(sub, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                    defined.add(sub.name)
                elif isinstance(sub, ast.Assign):
                    for target in sub.targets:
                        if isinstance(target, ast.Name):
                            defined.add(target.id)
                elif isinstance(sub, ast.Import):
                    for alias in sub.names:
                        defined.add(alias.asname or alias.name.split(".")[0])
                elif isinstance(sub, ast.ImportFrom):
                    for alias in sub.names:
                        if alias.name == "*":
                            return None
                        defined.add(alias.asname or alias.name)
    return defined


def _check_local_imports(tree: ast.AST, script: Path, base_dir: Path, job_env: dict) -> list[str]:
    """Catch missing local submodules (`from pkg.missing import x`) and missing local symbols (`from pkg.mod import bad`)
    statically via AST without executing any code."""
    search_dirs = [script.parent]
    if base_dir.resolve() != script.parent.resolve():
        search_dirs.append(base_dir)
    for raw in (job_env or {}).get("PYTHONPATH", "").split(os.pathsep):
        if raw and "$" not in raw:
            p = _resolve(raw, base_dir)
            if p.is_dir():
                search_dirs.append(p)
    problems: list[str] = []
    for node in tree.body:
        if not isinstance(node, ast.ImportFrom) or node.level or not node.module:
            continue
        mod_file, pkg_found = _local_module_file(node.module, search_dirs)
        if mod_file is None:
            if pkg_found and "." in node.module:
                problems.append(f"{script.name} imports {node.module}, which does not exist in the local package")
            continue
        defined = _defined_symbols(mod_file)
        if defined is None:
            continue
        is_pkg_init = mod_file.name == "__init__.py"
        missing_syms = []
        for alias in node.names:
            if alias.name == "*":
                continue
            if alias.name in defined:
                continue
            if is_pkg_init and (
                (mod_file.parent / f"{alias.name}.py").is_file()
                or (mod_file.parent / alias.name / "__init__.py").is_file()
            ):
                continue
            missing_syms.append(alias.name)
        if missing_syms:
            problems.append(
                f"{script.name} imports {', '.join(missing_syms)} from {node.module}, "
                f"which is not defined in {mod_file.name}"
            )
    return problems


def _check_argparse_flags(tree: ast.AST, script_label: str, script_args: list[str]) -> list[str]:
    """Conservative static check for argparse CLI flags passed to a Python script.

    Only activates when the script constructs an ArgumentParser, calls parse_args() (never parse_known_args() or
    add_subparsers()), and defines all add_argument() options as static string literals.
    """
    if not script_args:
        return []
    if any("$" in a or "`" in a or "{staged}" in a for a in script_args):
        return []
    has_parser = False
    has_parse_args = False
    parser_vars: set[str] = set()
    known_flags: set[str] = {"-h", "--help"}
    bool_flags: set[str] = {"-h", "--help"}
    required_groups: list[tuple[str, ...]] = []

    for node in ast.walk(tree):
        if isinstance(node, ast.Assign) and isinstance(node.value, ast.Call):
            fn = node.value.func
            fn_name = fn.attr if isinstance(fn, ast.Attribute) else (fn.id if isinstance(fn, ast.Name) else "")
            if fn_name == "ArgumentParser":
                has_parser = True
                for t in node.targets:
                    if isinstance(t, ast.Name):
                        parser_vars.add(t.id)
        elif isinstance(node, ast.Call):
            fn = node.func
            if isinstance(fn, ast.Attribute):
                if fn.attr in ("parse_known_args", "add_subparsers", "parse_intermixed_args", "parse_known_intermixed_args"):
                    return []  # dynamic / subcommand parser: skip conservatively
                if fn.attr == "parse_args":
                    has_parse_args = True
                elif fn.attr == "add_argument":
                    if any(isinstance(a, ast.Starred) for a in node.args):
                        return []
                    opts = []
                    for arg in node.args:
                        if not isinstance(arg, ast.Constant) or not isinstance(arg.value, str):
                            return []  # dynamic option name: skip conservatively
                        if arg.value.startswith("-"):
                            opts.append(arg.value)
                    if opts:
                        known_flags.update(opts)
                        action = None
                        required = False
                        for kw in node.keywords:
                            if kw.arg == "action" and isinstance(kw.value, ast.Constant) and isinstance(kw.value.value, str):
                                action = kw.value.value
                            elif kw.arg == "required" and isinstance(kw.value, ast.Constant) and kw.value.value is True:
                                required = True
                        if action in ("store_true", "store_false", "count", "help", "version"):
                            bool_flags.update(opts)
                        elif action is None and any(kw.arg == "action" for kw in node.keywords):
                            pass
                        if required:
                            required_groups.append(tuple(opts))
            elif isinstance(fn, ast.Name) and parser_vars:
                # If the parser variable is passed to another helper function, that helper may add flags dynamically.
                for a in node.args:
                    if isinstance(a, ast.Name) and a.id in parser_vars:
                        return []
                for kw in node.keywords:
                    if isinstance(kw.value, ast.Name) and kw.value.id in parser_vars:
                        return []

    if not (has_parser and has_parse_args) or len(known_flags) <= 2:
        return []

    seen_flags: set[str] = set()
    unknown_flags: list[str] = []
    i = 0
    while i < len(script_args):
        tok = script_args[i]
        if tok == "--":
            break
        if tok.startswith("--") and len(tok) > 2:
            flag = tok.split("=", 1)[0]
            seen_flags.add(flag)
            if flag not in known_flags:
                unknown_flags.append(flag)
            elif "=" not in tok and flag not in bool_flags:
                i += 1  # consume option value
        elif tok.startswith("-") and len(tok) == 2 and tok[1].isalpha():
            seen_flags.add(tok)
            if tok not in known_flags:
                unknown_flags.append(tok)
            elif tok not in bool_flags:
                i += 1
        i += 1

    problems: list[str] = []
    if unknown_flags:
        problems.append(f"{script_label} does not accept unrecognized argument(s): {', '.join(unknown_flags)}")
    if not (seen_flags & {"-h", "--help"}):
        for group in required_groups:
            if not (seen_flags & set(group)):
                problems.append(f"{script_label} requires argument {' / '.join(group)}")
    return problems


def _python_script(argv, base_dir, path, job_env, has_requirements) -> list[str]:
    script = _resolve(argv[1], base_dir)
    if not script.is_file():
        return [f"the script {argv[1]} does not exist in {base_dir}"]
    try:
        tree = ast.parse(script.read_bytes(), filename=str(script))
    except SyntaxError as exc:
        return [f"{argv[1]} has a syntax error at line {exc.lineno}: {exc.msg}"]
    problems = _check_argparse_flags(tree, argv[1], list(argv[2:]))
    if has_requirements:
        return problems  # its packages come from the requirements file, which is read when the job starts
    problems += _check_local_imports(tree, script, base_dir, job_env)
    # Walk the whole AST for import names (incl. dotted). Skip ImportError-guarded imports.
    names: set[str] = set()
    for node in ast.walk(tree):
        parent_try = None
        if isinstance(node, ast.Import):
            for alias in node.names:
                names.add(alias.name)  # dotted OK for find_spec
        elif isinstance(node, ast.ImportFrom) and not node.level and node.module:
            names.add(node.module)
    # Drop optional imports: those in a try whose except catches ImportError /
    # ModuleNotFoundError (body or handler), and imports nested in those handlers.
    guarded: set[str] = set()
    for node in ast.walk(tree):
        if not isinstance(node, ast.Try):
            continue
        catches_import_error = False
        for handler in node.handlers:
            types = []
            if isinstance(handler.type, ast.Tuple):
                types = list(handler.type.elts)
            elif handler.type is not None:
                types = [handler.type]
            type_names = set()
            for t in types:
                if isinstance(t, ast.Name):
                    type_names.add(t.id)
                elif isinstance(t, ast.Attribute):
                    type_names.add(t.attr)
            if type_names & {"ImportError", "ModuleNotFoundError"}:
                catches_import_error = True
                for sub in ast.walk(handler):
                    if isinstance(sub, ast.Import):
                        guarded |= {a.name for a in sub.names}
                    elif isinstance(sub, ast.ImportFrom) and sub.module:
                        guarded.add(sub.module)
        if catches_import_error:
            for sub in list(node.body) + list(node.orelse):
                for inner in ast.walk(sub):
                    if isinstance(inner, ast.Import):
                        guarded |= {a.name for a in inner.names}
                    elif isinstance(inner, ast.ImportFrom) and inner.module:
                        guarded.add(inner.module)
    names -= guarded
    search_dirs = [script.parent]
    if base_dir.resolve() != script.parent.resolve():
        search_dirs.append(base_dir)
    for raw in (job_env or {}).get("PYTHONPATH", "").split(os.pathsep):
        if raw and "$" not in raw:
            p = _resolve(raw, base_dir)
            if p.is_dir():
                search_dirs.append(p)
    # Prefer probing packages that are not clearly local files. For package-local
    # modules under job cwd, also verify the full dotted path resolves as a file /
    # package (not only that the top-level package exists).
    probe_names = set()
    for n in names:
        top = n.split(".")[0]
        local_top = any(
            (d / f"{top}.py").exists() or (d / top / "__init__.py").is_file() or (d / top).is_dir()
            for d in search_dirs
        )
        if local_top:
            if not _local_dotted_resolves(n, search_dirs):
                problems.append(
                    f"{argv[1]} imports {n}, which does not resolve under the job cwd "
                    f"(missing package-local module)"
                )
            elif "." in n:
                # find_spec still catches broken namespace / missing submodule edge cases.
                probe_names.add(n)
            continue
        probe_names.add(n)
    interpreter = argv[0] if "/" in argv[0] else shutil.which(argv[0], path=path)
    if not probe_names or not interpreter:
        return problems
    env = dict(os.environ)
    env.update(job_env or {})
    env["PATH"] = path
    # Resolve relative PYTHONPATH against job cwd, not the daemon.
    if env.get("PYTHONPATH"):
        parts = []
        for raw in env["PYTHONPATH"].split(os.pathsep):
            if not raw:
                continue
            p = Path(os.path.expanduser(raw))
            if not p.is_absolute():
                p = base_dir / p
            parts.append(str(p))
        env["PYTHONPATH"] = os.pathsep.join(parts)
    probe_paths = "\x1f".join(str(d) for d in search_dirs)
    try:
        probe = subprocess.run(
            [interpreter, "-c", _IMPORT_PROBE, str(base_dir), probe_paths, *sorted(probe_names)],
            capture_output=True, text=True, timeout=30, env=env, cwd=str(base_dir))
    except (OSError, subprocess.SubprocessError):
        return problems
    missing = sorted(probe.stdout.split())
    if probe.returncode == 0 and missing:
        problems.append(
            f"{argv[1]} imports {', '.join(missing)}, which this job's Python does not have (install it on the "
            "Spark, or submit with --checkout --requirements)"
        )
    return problems


_MODIFIES_PATH = re.compile(
    r"(?:^|[;&\n]\s*)(?:export\s+)?PATH=|(?:^|[;&\n]\s*)(?:source|\.)\s+\S*activate\b|\bconda\s+activate\b"
)
_STATIC_BAD = re.compile(r"[$`*?\[]|\{staged\}")


def _is_static_path(text: str) -> bool:
    return bool(text) and text != "-" and not _STATIC_BAD.search(text)


def _logical_shell_segments(script: str) -> list[str]:
    """Split a shell script into simple command segments (outside heredocs and comments), joining line continuations."""
    joined = re.sub(r"\\\r?\n", " ", script)
    segments: list[str] = []
    pending_heredocs: list[tuple[str, bool]] = []
    for raw_line in joined.splitlines():
        if pending_heredocs:
            delim, strip_tabs = pending_heredocs[0]
            cand = raw_line.lstrip("\t") if strip_tabs else raw_line
            if cand == delim:
                pending_heredocs.pop(0)
            continue
        stripped = raw_line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        for m in _HEREDOC_START.finditer(raw_line):
            pending_heredocs.append((m.group(3), m.group(1) == "-"))
        # Split simple chains on `&&`, `||`, `;` outside quotes.
        buf, mode, i, n = [], "n", 0, len(raw_line)
        while i < n:
            ch = raw_line[i]
            if mode == "s":
                buf.append(ch)
                if ch == "'":
                    mode = "n"
                i += 1
                continue
            if ch == "\\" and i + 1 < n:
                buf.append(ch)
                buf.append(raw_line[i + 1])
                i += 2
                continue
            if mode == "d":
                buf.append(ch)
                if ch == '"':
                    mode = "n"
                i += 1
                continue
            if ch == "'":
                mode = "s"
                buf.append(ch)
                i += 1
            elif ch == '"':
                mode = "d"
                buf.append(ch)
                i += 1
            elif ch == "#":
                break
            elif ch == ";" or raw_line.startswith("&&", i) or raw_line.startswith("||", i):
                seg = "".join(buf).strip()
                if seg:
                    segments.append(seg)
                buf = []
                i += 1 if ch == ";" else 2
            else:
                buf.append(ch)
                i += 1
        seg = "".join(buf).strip()
        if seg:
            segments.append(seg)
    return segments


def _tar_payload_problem(path: Path) -> str | None:
    """Empty or non-tar payloads that fail only after a long queue wait."""
    try:
        size = path.stat().st_size
    except OSError:
        return "is unreadable"
    if size <= 0:
        return "is empty (0 bytes)"
    try:
        head = path.read_bytes()[:262]
    except OSError:
        return "is unreadable"
    # gzip / bzip2 / xz compressed tar, or POSIX ustar magic at offset 257.
    if head.startswith(b"\x1f\x8b") or head.startswith(b"BZh") or head.startswith(b"\xfd7zXZ"):
        return None
    if len(head) >= 262 and head[257:262] in (b"ustar", b"ustar\x00"[:5]):
        return None
    # Raw tar often has ustar; some old archives lack magic — allow if size looks non-trivial
    # and first block is not all zeros.
    if size >= 512 and any(head[:512]):
        return None
    return "looks empty or corrupt (not a readable tar/compressed-tar)"


def _tar_extract_target(tokens: list[str]) -> tuple[str | None, str | None]:
    """For a `tar` extract invocation, return `(archive_path, dest_dir)` or `(None, None)`."""
    extract = False
    archive = None
    dest = None
    i = 1
    while i < len(tokens):
        tok = tokens[i]
        if tok in ("-C", "--directory") and i + 1 < len(tokens):
            dest = tokens[i + 1]
            i += 2
            continue
        if tok.startswith("--directory="):
            dest = tok.split("=", 1)[1]
            i += 1
            continue
        if tok == "--extract":
            extract = True
            i += 1
            continue
        if tok == "--file" and i + 1 < len(tokens):
            archive = tokens[i + 1]
            i += 2
            continue
        if tok.startswith("--file="):
            archive = tok.split("=", 1)[1]
            i += 1
            continue
        if (tok.startswith("-") and not tok.startswith("--")) or (i == 1 and re.fullmatch(r"[A-Za-z]+", tok)):
            flags = tok.lstrip("-")
            if "x" in flags:
                extract = True
            if "f" in flags:
                if flags.endswith("f") and i + 1 < len(tokens):
                    archive = tokens[i + 1]
                    i += 2
                    continue
                elif not flags.endswith("f"):
                    archive = flags.split("f", 1)[1]
        i += 1
    return (archive, dest) if extract else (None, None)


def _check_shell_invocations(script: str, base_dir: Path | None, path: str, job_env: dict,
                             has_requirements: bool, has_deps: bool, staged_names=()) -> list[str]:
    """Inspect static `cd`, `tar -xf`, `bash script.sh`, and `python script.py` commands inside `bash -c/-lc`."""
    if base_dir is None:
        return []
    cur_dir = base_dir
    script_env = dict(job_env or {})
    mutated_dirs: set[Path] = set()
    problems: list[str] = []

    def _dir_mutated(target: Path) -> bool:
        try:
            rt = target.resolve()
        except OSError:
            return False
        return any(rt == md or rt.is_relative_to(md) for md in mutated_dirs)

    for seg in _logical_shell_segments(script):
        if "|" in seg and "||" not in seg:
            continue  # pipelines are skipped conservatively
        try:
            tokens = shlex.split(seg, posix=True)
        except ValueError:
            continue
        if not tokens:
            continue
        # Strip redirections and leading VAR=VAL assignments.
        clean_tokens: list[str] = []
        seg_env = dict(script_env)
        idx = 0
        while idx < len(tokens) and _ASSIGN.match(tokens[idx]):
            k, v = tokens[idx].split("=", 1)
            seg_env[k] = v
            idx += 1
        while idx < len(tokens):
            tok = tokens[idx]
            if tok in (">", ">>", "<", "2>", "1>", "&>"):
                idx += 2
                continue
            if re.match(r"^[0-9]*[<>]", tok):
                idx += 1
                continue
            clean_tokens.append(tok)
            idx += 1
        if not clean_tokens:
            continue
        cmd = clean_tokens[0]
        if cmd == "export":
            for item in clean_tokens[1:]:
                if "=" in item:
                    k, v = item.split("=", 1)
                    script_env[k] = v
            continue
        if cmd == "cd":
            if len(clean_tokens) >= 2 and _is_static_path(clean_tokens[1]):
                cur_dir = _resolve(clean_tokens[1], cur_dir)
            else:
                return problems  # dynamic cd: stop tracking paths conservatively
            continue
        cmd_base = os.path.basename(cmd)
        if cmd_base in ("cp", "rsync", "git", "unzip", "mkdir", "mv", "ln", "install", "tee", "curl", "wget"):
            try:
                mutated_dirs.add(cur_dir.resolve())
                if len(clean_tokens) >= 2 and _is_static_path(clean_tokens[-1]):
                    mutated_dirs.add(_resolve(clean_tokens[-1], cur_dir).resolve())
            except OSError:
                pass
            continue
        if cmd_base == "tar":
            archive, dest = _tar_extract_target(clean_tokens)
            if archive is not None:
                if not has_deps and _is_static_path(archive) and not _dir_mutated(cur_dir):
                    arch_path = _resolve(archive, cur_dir)
                    if not arch_path.exists():
                        bname = Path(archive).name
                        if bname in staged_names:
                            problems.append(
                                f"tar archive {archive!r} does not exist in {cur_dir} "
                                f"(staged file {bname!r} lives at {{staged}}/{bname})"
                            )
                        else:
                            problems.append(f"tar archive {archive} does not exist in {cur_dir}")
                    else:
                        bad = _tar_payload_problem(arch_path)
                        if bad:
                            problems.append(f"tar archive {archive} {bad}")
                try:
                    target_dir = _resolve(dest, cur_dir) if (dest and _is_static_path(dest)) else cur_dir
                    mutated_dirs.add(target_dir.resolve())
                except OSError:
                    pass
            continue
        if has_deps:
            continue
        if _SHELL.match(cmd_base) and len(clean_tokens) >= 2 and clean_tokens[1].endswith(".sh") and _is_static_path(clean_tokens[1]):
            sh_path = _resolve(clean_tokens[1], cur_dir)
            if not _dir_mutated(sh_path.parent) and not sh_path.is_file():
                bname = Path(clean_tokens[1]).name
                if bname in staged_names:
                    problems.append(
                        f"the script {clean_tokens[1]} does not exist in {cur_dir} "
                        f"(staged file {bname!r} lives at {{staged}}/{bname})"
                    )
                else:
                    problems.append(f"the script {clean_tokens[1]} does not exist in {cur_dir}")
            continue
        if _PYTHON.match(cmd_base):
            interp, script_arg, script_args = _split_python_invocation(clean_tokens)
            if script_arg and script_arg.endswith(".py") and _is_static_path(script_arg):
                script_path = _resolve(script_arg, cur_dir)
                if not _dir_mutated(script_path.parent):
                    if "/" in interp and _is_static_path(interp):
                        interp_path = _resolve(interp, cur_dir)
                        if not interp_path.exists():
                            problems.append(f"the command {interp} does not exist")
                            continue
                    problems += _python_script([interp, script_arg, *script_args], cur_dir, path, seg_env, has_requirements)
    return problems


def _shell_string(script, path, has_requirements, base_dir: Path | None = None, job_env: dict | None = None,
                  has_deps: bool = False, staged_names=()) -> list[str]:
    if _is_empty_script(script):
        return ["the shell command is empty: it would run nothing (give it a command, or do not pass -c)"]
    try:
        syntax = subprocess.run(["bash", "-n", "-c", script], capture_output=True, text=True, timeout=30)
    except (OSError, subprocess.SubprocessError):
        return []
    if syntax.returncode != 0:
        return [f"the shell command has a syntax error: {syntax.stderr.strip()[-300:]}"]
    problems: list[str] = []
    if not has_requirements and not _MODIFIES_PATH.search(script):
        known = _builtins()
        commands, defined = shell_commands(script)
        seen = set()
        for word in commands:
            if word in known or word in defined or word in seen:
                continue
            seen.add(word)
            if shutil.which(word, path=path) is None:
                problems.append(
                    f"the command {word!r} is used by the job but is not on PATH on this machine"
                    + _missing_cmd_hint(word))
    problems += _check_shell_invocations(script, base_dir, path, job_env or {}, has_requirements, has_deps, staged_names)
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
    state = provenance.git_state(os.path.expanduser(cwd), ignore_pycache=True)
    if state is None:
        return f"a bench needs a git repository at --cwd, and {cwd} is not one; use --checkout REPO@REF"
    if state["dirty"] or state["untracked"]:
        dirty_files = state["dirty_files"] or []
        files = ", ".join(dirty_files[:5]) or f"{state['untracked']} untracked file(s)"
        pyc_hint = ""
        tracked_pyc = [f for f in dirty_files if provenance._is_pycache_path(f)]
        if tracked_pyc:
            pyc_hint = f" (untrack bytecode with `git rm --cached {tracked_pyc[0].strip()}`)"
        return (f"a bench needs a clean tree and {cwd} has uncommitted or untracked changes ({files}){pyc_hint}; "
                "commit them, or use --checkout REPO@REF so the run is in a clean copy")
    return None


# -- advice -----------------------------------------------------------------
# Notes are not refusals. They tell an agent, when it submits, what dgxq will do to the containers its job starts,
# so it designs the job around that: extract what it needs inside the job, or hold a session until it is done.

_STARTS_CONTAINERS = re.compile(
    r"\bdocker[ -]compose\b[^\n;&|]*\b(?:up|start|restart|create)\b|\bdocker\s+(?:run|start|restart)\b|\bdocker\s+compose\b[^\n;&|]*\b(?:up|start|restart|create)\b")
_COMPOSE_IN_SCRIPT = re.compile(r"\bdocker[ -]compose\b|\bdocker\s+compose\b")
_LONG_SLEEP = re.compile(r"\bsleep\s+(infinity|\d+(?:\.\d+)?\s*[smhd]?)\b")
_SLEEP_UNITS = {"": 1, "s": 1, "m": 60, "h": 3600, "d": 86400}
_TEXT_LIMIT = 200_000
LONG_SLEEP_S = 600.0

NOTE_CONTAINERS = (
    "this job starts containers. dgxq removes every container a job starts when the job ends (their logs are saved "
    "under containers/ in $DGXQ_JOB_DIR, and `--collect CONTAINER:PATH` copies a file out first), so anything else "
    "inside them is gone: have the job copy results to $DGXQ_JOB_DIR or a bind-mounted directory before it exits. "
    "For compose stacks, pass `--needs-stack COMPOSE_FILE` so dgxq manages the stack lifecycle; to keep a stack up "
    "across several steps, use `dgxq session start --hold --reason TEXT`, run each step "
    "with `dgxq session exec`, extract what you need, then `dgxq session end`.")
NOTE_SLEEP = (
    "this job just waits: a sleep that long holds a queue slot and ends, taking its containers with it, the moment "
    "anyone cancels it or a deploy needs the queue. Use `dgxq session start --hold --reason TEXT` instead: "
    "it is released by you, shows who holds it and why, and records every step with its time and power.")
NOTE_HARD_AFTER = (
    "hard `--after` waits for success and cancels this job if the dependency fails or is cancelled — overnight "
    "fleets then burn hours of queue wait (#1011 waited 5h then cancelled). Prefer `--after-any` for soft order; "
    "use hard `--after` with `--strict-after` only when a strict success gate is intentional.")
NOTE_CONTROL_BLOCKED = (
    "queue control is not open: this job will queue but will not start until an operator runs `dgxq resume` "
    "(deploy drain / pause). `status --brief` should show DRAINING or PAUSED, not free.")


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


def _last_fail_note(store, job: dict) -> str | None:
    """When the same owner+label recently failed, tell the agent not to thrash."""
    if store is None:
        return None
    owner, label = job.get("owner"), job.get("label")
    if not owner or not label:
        return None
    from . import breaker, triage as triage_mod
    window = breaker.window_s()
    now = store.clock()
    latest = None
    for ended in store.ended_since(now - window):
        if ended.get("owner") != owner or not breaker._labels_match(ended.get("label"), label):
            continue
        if ended.get("state") not in ("failed", "lost"):
            continue
        if latest is None or (ended.get("ended_at") or 0) > (latest.get("ended_at") or 0):
            latest = ended
    if latest is None:
        return None
    # A later nontrivial done clears the warning.
    for ended in store.ended_since(now - window):
        if ended.get("owner") != owner or not breaker._labels_match(ended.get("label"), label):
            continue
        if ended.get("state") == "done" and (ended.get("ended_at") or 0) > (latest.get("ended_at") or 0):
            if (ended.get("kind") or "gpu") == "light":
                continue
            return None
    primary = triage_mod.primary(latest) or {}
    kind = primary.get("kind") or "unknown"
    summary = primary.get("summary") or (latest.get("reason") or "failed")[:120]
    return (
        f"label '{label}' last failed as #{latest['id']} ({kind}: {summary}). "
        f"Do not resubmit until the cause is fixed; renaming (-v2/-r2) does not dodge the breaker; "
        f"it trips after {breaker.failures_needed()} same-family or "
        f"{breaker.any_failures_needed()} any-kind failures."
    )


NOTE_EXPECT_NO_INPUTS = (
    "this bench has --expect-count but no --require-input; a missing secondary file "
    "(manifest, xlsx, shard list) often fails only after a long queue wait — pin datasets with --require-input")
NOTE_APPLEDOUBLE = (
    "a --require-input path looks like an AppleDouble sidecar (._*); macOS resource forks are not documents — "
    "point at the real file and skip ._* in discovery")
NOTE_EXPECT_NO_PROGRESS = (
    "this bench has --expect-count but the command does not look like it writes $DGXQ_PROGRESS / "
    "`dgxq progress`; agents cannot answer ETA on multi-arm runs — write "
    '{"done":N,"total":M} to $DGXQ_PROGRESS (or `dgxq progress --done N --total M`)')

_PROGRESS_WRITER = re.compile(
    r"DGXQ_PROGRESS|dgxq\s+progress|progress\.json|progress\.write\b|write_progress\b",
    re.I,
)


def _looks_like_progress_writer(job: dict) -> bool:
    text = _job_text(job) or ""
    if not text:
        # python -c / bare argv often never opens a script file — still search argv.
        text = " ".join(str(a) for a in (job.get("argv") or []))
    return bool(_PROGRESS_WRITER.search(text))


def advise(job: dict, *, control: str | None = None, store=None) -> list[str]:
    """Notes for a job that is about to be queued. A session's own steps are not known yet, so it gets none."""
    if job.get("session"):
        return []
    notes = []
    if control in ("draining", "paused"):
        notes.append(NOTE_CONTROL_BLOCKED)
    if job.get("after_ids") and (job.get("kind") or "gpu") in ("gpu", "bench"):
        notes.append(NOTE_HARD_AFTER)
    fail_note = _last_fail_note(store, job)
    if fail_note:
        notes.append(fail_note)
    if job.get("kind") == "bench":
        if job.get("expect_count") is not None and not (job.get("require_inputs") or []):
            notes.append(NOTE_EXPECT_NO_INPUTS)
        if job.get("expect_count") is not None and not _looks_like_progress_writer(job):
            notes.append(NOTE_EXPECT_NO_PROGRESS)
        for spec in job.get("require_inputs") or []:
            path = str(spec).split(":", 1)[0]
            name = Path(path).name
            if name.startswith("._"):
                notes.append(NOTE_APPLEDOUBLE)
                break
        return notes
    text = _job_text(job)
    if not text:
        return notes
    if _sleep_seconds(text) >= LONG_SLEEP_S:
        notes.append(NOTE_SLEEP)
    if _STARTS_CONTAINERS.search(text) and not job.get("stack") and not job.get("collect"):
        notes.append(NOTE_CONTAINERS)
    return notes
