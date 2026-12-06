"""Managed workspaces: a job asks for `--checkout REPO@REF` (or REPO#PR) and gets a clean checkout of exactly that
commit, with an optional virtualenv built once per requirements file and shared. The commit is recorded, so a result
names the code that made it, and nobody has to `git pull` on the shared box and hope.

Layout under the dgxq home:
  repos/<id>.git      one bare mirror per repository, fetched on demand
  work/<job id>/      the job's worktree, a detached checkout of the resolved sha (removed after a TTL)
  venvs/<hash>/       a virtualenv per requirements hash, reused by every job that needs the same packages
"""

from __future__ import annotations

import fcntl
import hashlib
import os
import re
import shutil
import subprocess
import sys
import time
from contextlib import contextmanager
from pathlib import Path

from . import staging

REF_OK = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._/@~^+-]*$")
LOCAL_REPO_OK = re.compile(r"^local:[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
FULL_SHA_OK = re.compile(r"^(?:[0-9a-f]{40}|[0-9a-f]{64})$")
SETUP_TIMEOUT_S = 1800.0


class WorkspaceError(Exception):
    """The checkout cannot be made. The message is shown to the person who asked, so it says what to change."""


def _float_env(name, default):
    try:
        return float(os.environ.get(name, default))
    except ValueError:
        return float(default)


# -- the request -----------------------------------------------------------

def _allow_matches(repo: str, prefix: str) -> bool:
    """Boundary-aware allowlist matching so /allowed does not match /allowed-evil or /allowed/../etc."""
    if "://" in prefix:
        if "://" not in repo:
            return False
        from urllib.parse import urlsplit
        rp, pp = urlsplit(repo), urlsplit(prefix)
        if rp.scheme != pp.scheme or (rp.hostname or "").lower() != (pp.hostname or "").lower() or rp.port != pp.port:
            return False
        if ".." in Path(rp.path).parts:
            return False
        p_path = pp.path.rstrip("/")
        r_path = rp.path.rstrip("/")
        return not p_path or r_path == p_path or r_path.startswith(p_path + "/")
    if prefix.startswith("git@") or (":" in prefix and not prefix.startswith("/")):
        if ".." in Path(repo.split(":", 1)[-1]).parts:
            return False
        p = prefix.rstrip("/")
        return repo == p or repo.startswith(p + "/") or (prefix.endswith(":") and repo.startswith(prefix))
    # Local filesystem path
    if "://" in repo:
        return False
    try:
        return Path(repo).resolve().is_relative_to(Path(prefix).resolve())
    except (OSError, ValueError):
        return False


def parse_spec(spec: str) -> dict:
    """`REPO@REF` (a sha, branch or tag), `REPO#N` (pull request N), or a bare REPO (its HEAD).

    A ref cannot contain ':', which tells `git@github.com:org/repo.git` (a user, no ref) from `repo@main`.
    `ssh://user@host/org/repo.git` is also recognized when the '@' sits inside the authority part."""
    spec = (spec or "").strip()
    if not spec:
        raise ValueError("--checkout needs REPO@REF or REPO#PR")
    match = re.fullmatch(r"(.+)#(\d+)", spec)
    if match:
        out = {"repo": match.group(1), "ref": None, "pr": int(match.group(2))}
    else:
        repo, sep, ref = spec.rpartition("@")
        # If '@' sits inside URL authority (e.g. ssh://git@host/org/repo.git), it is a username, not a ref.
        in_authority = "://" in repo and "/" not in repo.split("://", 1)[1]
        if sep and repo and ref and ":" not in ref and not in_authority:
            out = {"repo": repo, "ref": ref, "pr": None}
        else:
            out = {"repo": spec, "ref": "HEAD", "pr": None}
    validate(out)
    return out


def validate(checkout: dict) -> None:
    """Refuse what could be mistaken for a git option or escape the checkout. The daemon runs this on every
    submission, whatever the client."""
    repo, ref, pr = checkout.get("repo"), checkout.get("ref"), checkout.get("pr")
    if checkout.get("local") is not None:
        # A --checkout-local upload: the bundle came with the submit, so there is no URL to allow-list.
        if not isinstance(repo, str) or not LOCAL_REPO_OK.match(repo) or pr is not None:
            raise ValueError("checkout-local: the repository name must be a plain name")
        if not isinstance(ref, str) or not FULL_SHA_OK.match(ref):
            raise ValueError("checkout-local: the base must be a full commit sha")
        return
    if not isinstance(repo, str) or not repo or repo.startswith("-") or "\n" in repo or "\0" in repo:
        raise ValueError("checkout repo must be a path or URL that does not start with '-'")
    if repo.startswith("ext::") or "::" in repo:
        raise ValueError("checkout repo: git transport helpers are not allowed")
    if pr is not None:
        if isinstance(pr, bool) or not isinstance(pr, int) or pr <= 0:
            raise ValueError("checkout pr must be a positive pull request number")
    elif not isinstance(ref, str) or not REF_OK.match(ref) or ".." in ref:
        raise ValueError(f"checkout ref {ref!r} is not a plain sha, branch or tag")
    allow = [p.strip() for p in os.environ.get("DGXQ_CHECKOUT_ALLOW", "").split(",") if p.strip()]
    if allow and not any(_allow_matches(repo, p) for p in allow):
        raise ValueError(f"checkout repo {repo!r} is not under an allowed prefix: {', '.join(allow)}")


def check_subdir(cwd) -> None:
    """With a checkout, --cwd is a directory inside it."""
    if cwd is None:
        return
    p = Path(cwd)
    if p.is_absolute() or ".." in p.parts:
        raise ValueError("with --checkout, --cwd must be a relative path inside the checkout")


def default_project(checkout: dict) -> str:
    name = re.split(r"[/:]", checkout["repo"].rstrip("/"))[-1]
    return re.sub(r"\.git$", "", name) or "unknown"


# -- git -------------------------------------------------------------------

# Variables that point git at one particular repository. A daemon started from inside a git hook, or by a tool that
# set them, would otherwise aim every command here at that repository instead of the mirror it names.
REPO_ENV = ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_OBJECT_DIRECTORY", "GIT_ALTERNATE_OBJECT_DIRECTORIES",
            "GIT_COMMON_DIR", "GIT_PREFIX", "GIT_NAMESPACE", "GIT_QUARANTINE_PATH")


def clean_env(env=None):
    return {k: v for k, v in (os.environ if env is None else env).items() if k not in REPO_ENV}


def github_token_file() -> Path:
    """Where a read-only GitHub token lives. The daemon reads the mode, never the contents, except inside the
    askpass helper git itself runs."""
    raw = os.environ.get("DGXQ_GITHUB_TOKEN_FILE")
    return Path(raw).expanduser() if raw else Path.home() / ".config" / "dgxq" / "github_token"


def github_token_problem(path: Path | None = None) -> str | None:
    """Why the token file cannot be used, or None when it is absent or mode 600. Never reads the file."""
    path = github_token_file() if path is None else path
    if not path.exists():
        return None
    if not path.is_file():
        return f"github token path {path} is not a file"
    mode = path.stat().st_mode & 0o777
    if mode != 0o600:
        return f"github token file {path} must be mode 600 (it is {mode:04o})"
    return None


# Git calls this with the prompt as its argument. It prints a username or the token, and only for github.com.
# The token is read here and nowhere else, so it never lands in argv, the job environment, or an error string.
_ASKPASS_BODY = """
import os, sys
from pathlib import Path
prompt = " ".join(sys.argv[1:]).lower()
if "github.com" not in prompt:
    raise SystemExit(1)
path = Path(os.environ["DGXQ_GITHUB_TOKEN_FILE"])
if not path.is_file() or (path.stat().st_mode & 0o777) != 0o600:
    raise SystemExit(1)
token = path.read_text(encoding="utf-8").strip()
if not token or any(ch in token for ch in "\\n\\r\\x00 "):
    raise SystemExit(1)
if "username" in prompt:
    sys.stdout.write("x-access-token\\n")
elif "password" in prompt:
    sys.stdout.write(token + "\\n")
else:
    raise SystemExit(1)
"""


def github_askpass() -> Path | None:
    """The helper git uses for https://github.com, written atomically beside the token file. None when no token is
    configured. A token file that is not mode 600 is refused before git runs."""
    problem = github_token_problem()
    if problem:
        raise WorkspaceError(problem + "; fix the mode or remove the file. Nothing was fetched")
    path = github_token_file()
    if not path.is_file():
        return None
    helper = path.parent / "github-askpass"
    expected = "#!" + sys.executable + "\n" + _ASKPASS_BODY
    try:
        if helper.is_file() and (helper.stat().st_mode & 0o777) == 0o700 and helper.read_text() == expected:
            return helper
    except OSError:
        pass
    # Atomic temp-file + os.replace avoids ETXTBSY when concurrent git processes execute the helper.
    tmp = path.parent / f".github-askpass.{os.getpid()}.{time.monotonic_ns()}.tmp"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o700)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(expected)
        os.chmod(tmp, 0o700)
        os.replace(tmp, helper)
    finally:
        if tmp.exists():
            tmp.unlink(missing_ok=True)
    return helper


def _scrub(text: str) -> str:
    """Drop any user:password git folded into a URL. The rest of an error is safe to show."""
    return re.sub(r"(https?://)(?:[^/\s:@]+:[^/\s@]+@)", r"\1", text or "")


def _git(args, cwd=None, timeout=300.0, use_askpass: bool | None = None, umask: int | None = None):
    env = {**clean_env(), "GIT_TERMINAL_PROMPT": "0", "GIT_ALLOW_PROTOCOL": "file:https:ssh:git", "LC_ALL": "C"}
    if use_askpass is None:
        use_askpass = any(isinstance(a, str) and a.startswith("https://github.com/") for a in args)
    helper = github_askpass() if use_askpass else None
    if helper is None:
        env["GIT_ASKPASS"] = "true"
    else:
        env["GIT_ASKPASS"] = str(helper)
        env["DGXQ_GITHUB_TOKEN_FILE"] = str(github_token_file())
    kw = {"umask": umask} if (umask is not None and os.name == "posix") else {}
    try:
        out = subprocess.run(["git", *args], cwd=cwd, env=env, capture_output=True, text=True, timeout=timeout, **kw)
    except subprocess.TimeoutExpired:
        raise WorkspaceError(f"git {args[0]} timed out after {timeout:.0f}s") from None
    except OSError as exc:
        raise WorkspaceError(f"cannot run git: {exc}") from None
    return out.returncode, _scrub(out.stdout).strip(), _scrub(out.stderr).strip()


def _must(args, cwd=None, timeout=300.0, what=None, use_askpass: bool = False, umask: int | None = None):
    rc, out, err = _git(args, cwd, timeout, use_askpass=use_askpass, umask=umask)
    if rc != 0:
        raise WorkspaceError(f"{what or 'git ' + args[0]} failed: {_scrub(err or out)[-400:]}")
    return out


@contextmanager
def _lock(path: Path):
    """One writer at a time for a mirror or a venv; other jobs wait, then find the work done."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(str(path) + ".lock", "w") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


def mirror_path(home, repo: str) -> Path:
    return Path(home) / "repos" / (hashlib.sha256(repo.encode()).hexdigest()[:16] + ".git")


def sync_mirror(home, repo: str) -> Path:
    mirror = mirror_path(home, repo)
    https_github = repo.lower().startswith("https://") and "github.com" in repo.lower()
    with _lock(mirror):
        if (mirror / "HEAD").exists():
            _must(["remote", "update", "--prune"], cwd=mirror, what=f"fetching {repo}", use_askpass=https_github)
        else:
            tmp = mirror.with_name(mirror.name + ".tmp")
            shutil.rmtree(tmp, ignore_errors=True)
            _must(["clone", "--mirror", "--", repo, str(tmp)], what=f"cloning {repo}", use_askpass=https_github)
            tmp.rename(mirror)
    return mirror


def resolve(mirror: Path, checkout: dict) -> str:
    """The full sha the request names, or an error saying what was not found."""
    if checkout.get("pr") is not None:
        candidates = [f"refs/pull/{checkout['pr']}/head"]
        label = f"pull request {checkout['pr']}"
    else:
        ref = checkout["ref"]
        candidates = [ref, f"refs/heads/{ref}", f"refs/tags/{ref}", f"refs/remotes/origin/{ref}"]
        label = f"ref {ref!r}"
    for candidate in candidates:
        rc, out, _ = _git(["rev-parse", "--verify", "--quiet", f"{candidate}^{{commit}}"], cwd=mirror, timeout=30.0)
        if rc == 0 and out:
            return out
    raise WorkspaceError(f"{label} not found in {checkout['repo']}")


# -- one job's workspace ---------------------------------------------------

def work_dir(home, job_id: int) -> Path:
    return Path(home) / "work" / str(job_id)


def venv_key(requirements: Path) -> str:
    """Same file contents and same Python, same venv."""
    digest = hashlib.sha256()
    digest.update(requirements.read_bytes())
    digest.update(sys.version.encode())
    return digest.hexdigest()[:20]


def ensure_venv(home, requirements: Path, cwd: Path | None = None) -> tuple[Path, bool]:
    """(venv path, whether it was built now). A venv is built once; a failed build leaves nothing behind."""
    if not requirements.is_file():
        raise WorkspaceError(f"requirements file not found in the checkout: {requirements.name}")
    venv = Path(home) / "venvs" / venv_key(requirements)
    marker = venv / ".dgxq-ok"
    with _lock(venv):
        if marker.exists():
            marker.touch()  # last use, for the TTL sweep
            return venv, False
        shutil.rmtree(venv, ignore_errors=True)
        timeout = _float_env("DGXQ_SETUP_TIMEOUT_S", SETUP_TIMEOUT_S)
        try:
            for args, what in (([sys.executable, "-m", "venv", str(venv)], "creating the virtualenv"),
                               ([str(venv / "bin" / "pip"), "install", "--disable-pip-version-check", "-r",
                                 str(requirements)], "installing requirements")):
                out = subprocess.run(args, cwd=str(cwd) if cwd else None, capture_output=True, text=True, timeout=timeout)
                if out.returncode != 0:
                    tail = "\n".join((out.stderr or out.stdout).strip().splitlines()[-6:])
                    raise WorkspaceError(f"{what} failed:\n{tail}")
            marker.write_text(requirements.read_text(errors="replace")[:4000])
        except subprocess.TimeoutExpired:
            shutil.rmtree(venv, ignore_errors=True)
            raise WorkspaceError(f"building the virtualenv took longer than {timeout:.0f}s") from None
        except WorkspaceError:
            shutil.rmtree(venv, ignore_errors=True)
            raise
        except OSError as exc:
            shutil.rmtree(venv, ignore_errors=True)
            raise WorkspaceError(f"cannot build the virtualenv: {exc}") from None
    return venv, True


def discard_incomplete_venv(venv_path) -> bool:
    """Remove a venv directory that never got a .dgxq-ok marker (crashed/partial setup). Leaves good shared envs."""
    path = Path(venv_path)
    if not path.is_dir() or path.name == "" or ".." in path.parts:
        return False
    if not path.parent.name == "venvs":
        return False
    marker = path / ".dgxq-ok"
    if marker.exists():
        return False
    with _lock(path):
        if marker.exists():
            return False
        shutil.rmtree(path, ignore_errors=True)
    return True


def local_mirror(home, checkout: dict) -> Path:
    """The mirror for a --checkout-local upload: the commit comes from the bundle the submit brought, not a URL.
    Objects accumulate in the mirror across uploads, and are removed with the mirror."""
    local = checkout["local"]
    bundle = Path(home) / staging_dir(local) / staging.CHECKOUT_BUNDLE
    if not bundle.is_file():
        raise WorkspaceError("the checkout bundle for this job is missing from the daemon")
    mirror = mirror_path(home, checkout["repo"])
    with _lock(mirror):
        if not (mirror / "HEAD").exists():
            tmp = mirror.with_name(mirror.name + ".tmp")
            shutil.rmtree(tmp, ignore_errors=True)
            _must(["init", "--bare", "--quiet", str(tmp)], what="creating the local mirror")
            tmp.rename(mirror)
        _must(["fetch", "--no-tags", "--quiet", str(bundle), f"HEAD:refs/dgxq/local/{checkout['ref']}"],
              cwd=mirror, what="reading the uploaded checkout bundle")
        seen = mirror / LOCAL_SEEN
        seen.mkdir(exist_ok=True)
        (seen / checkout["ref"]).touch()  # the marker the sweep reads: when a local ref was last used
    return mirror


LOCAL_SEEN = "dgxq-local-seen"  # per mirror: one empty file per --checkout-local sha, touched on every upload
LOCAL_REF = "refs/dgxq/local/"


def prune_local_refs(home, store, now: float, ttl_s: float) -> int:
    """Remove --checkout-local refs that no upload has touched for ttl_s, then let git drop their objects.
    Only mirrors that have seen markers are considered, so a clone of a URL repo is never pruned. A sha that a
    queued or running job names is kept. Returns the number of refs removed."""
    repos = Path(home) / "repos"
    if not repos.is_dir():
        return 0
    live = {(job.get("checkout") or {}).get("ref") for job in [*store.running(), *store.queued()]}
    removed = 0
    for mirror in sorted(repos.iterdir()):
        seen = mirror / LOCAL_SEEN
        if not seen.is_dir():
            continue
        with _lock(mirror):
            expired = []
            for marker in seen.iterdir():
                if marker.name in live:
                    continue
                try:
                    if now - marker.stat().st_mtime > ttl_s:
                        expired.append(marker)
                except FileNotFoundError:
                    pass
            if not expired:
                continue
            for marker in expired:
                _must(["update-ref", "-d", f"{LOCAL_REF}{marker.name}"], cwd=mirror, what="dropping a local ref")
                marker.unlink(missing_ok=True)
                removed += 1
            _must(["gc", "--prune=now", "--quiet"], cwd=mirror, timeout=600.0, what="collecting the local mirror")
    return removed


def staging_dir(local: dict) -> str:
    rel = (local or {}).get("dir") or ""
    if not staging.DIR_OK.match(rel):
        raise WorkspaceError("the checkout-local upload names no staging directory")
    return rel


def prepare(home, job_id: int, checkout: dict, requirements: str | None = None, subdir: str | None = None) -> dict:
    """Check out the requested commit for one job, and build or reuse its virtualenv. Raises WorkspaceError."""
    t0 = time.monotonic()
    local = checkout.get("local")
    mirror = local_mirror(home, checkout) if local is not None else sync_mirror(home, checkout["repo"])
    sha = resolve(mirror, checkout)
    work = work_dir(home, job_id)
    shutil.rmtree(work, ignore_errors=True)
    work.parent.mkdir(parents=True, exist_ok=True)
    with _lock(mirror):  # worktree registration writes the mirror's metadata
        _git(["worktree", "prune"], cwd=mirror, timeout=30.0)
        _must(["worktree", "add", "--detach", "--", str(work), sha], cwd=mirror, what="checking out", umask=0o022)
    try:
        os.chmod(work, 0o755)
    except OSError:
        pass
    resolved_work = work.resolve()
    patched = False
    if local is not None and local.get("patch_sha256"):
        patch = Path(home) / staging_dir(local) / staging.CHECKOUT_PATCH
        if not patch.is_file():
            raise WorkspaceError("the uncommitted changes for this job are missing from the daemon")
        rc, _out, err = _git(["apply", "--whitespace=nowarn", str(patch)], cwd=resolved_work, timeout=120.0, umask=0o022)
        if rc != 0:
            raise WorkspaceError(f"the uncommitted changes do not apply to {sha[:10]}: {err[-300:]}")
        patched = True
    cwd = (work / subdir).resolve() if subdir else resolved_work
    if not cwd.is_relative_to(resolved_work):
        raise WorkspaceError(f"--cwd {subdir!r} escapes the checkout directory")
    if not cwd.is_dir():
        raise WorkspaceError(f"--cwd {subdir!r} does not exist in the checkout at {sha[:10]}")
    info = {"repo": checkout["repo"], "ref": checkout.get("ref"), "pr": checkout.get("pr"), "sha": sha,
            "worktree": str(resolved_work), "cwd": str(cwd), "venv": None, "venv_built": None, "requirements": None}
    if local is not None:
        info["local"] = {"base_sha": sha, "bundle_sha256": local.get("bundle_sha256"),
                         "patch_sha256": local.get("patch_sha256"), "patch_bytes": local.get("patch_bytes") or 0,
                         "dirty": patched, "allow_dirty": bool(local.get("allow_dirty"))}
    if requirements:
        req = (work / requirements).resolve()
        if not req.is_relative_to(resolved_work):
            raise WorkspaceError("the requirements file must be inside the checkout")
        venv, built = ensure_venv(home, req, cwd=work)
        info.update(venv=str(venv), venv_built=built, requirements=requirements)
    info["setup_s"] = round(time.monotonic() - t0, 2)
    return info


def job_env(info: dict, env: dict) -> dict:
    """Environment additions for a prepared workspace: the venv first on PATH, and where the checkout is."""
    out = dict(env)
    out["DGXQ_WORKTREE"] = info["worktree"]
    out["DGXQ_CHECKOUT_SHA"] = info["sha"]
    if info.get("venv"):
        out["VIRTUAL_ENV"] = info["venv"]
        out["PATH"] = f"{info['venv']}/bin:{env.get('PATH') or os.environ.get('PATH', '')}"
    return out


def _tree_bytes(path: Path) -> int:
    total = 0
    for root, _dirs, files in os.walk(path):
        for name in files:
            try:
                total += os.lstat(os.path.join(root, name)).st_size
            except OSError:
                pass
    return total


def _evict_to_cap(home, store, work_root: Path, cap_bytes: float) -> int:
    """DGXQ_WORK_MAX_MB: when work/ is over the cap, the worktrees of the longest-finished jobs go first until it fits.
    Queued and running jobs are never evicted, and their bytes still count toward the cap."""
    dirs = [p for p in work_root.iterdir() if p.is_dir() and p.name.isdigit()]
    sizes = {p: _tree_bytes(p) for p in dirs}
    total = sum(sizes.values())
    if total <= cap_bytes:
        return 0
    finished = []
    for path in dirs:
        job = store.get(int(path.name))
        if job is not None and job["state"] in ("queued", "running"):
            continue
        try:
            ended = (job or {}).get("ended_at") or path.stat().st_mtime
        except FileNotFoundError:
            continue
        finished.append((ended, int(path.name), path))
    evicted = 0
    for _ended, job_id, path in sorted(finished):
        if total <= cap_bytes:
            break
        if remove_work(home, job_id):
            total -= sizes[path]
            evicted += 1
    return evicted


def remove_work(home, job_id: int) -> bool:
    """Delete a job's worktree and its registration. True when something was removed."""
    work = work_dir(home, job_id)
    if not work.exists():
        return False
    mirror = None
    try:
        gitfile = (work / ".git").read_text().strip()
        if gitfile.startswith("gitdir:"):
            mirror = Path(gitfile[7:].strip()).parent.parent
    except OSError:
        pass
    shutil.rmtree(work, ignore_errors=True)
    if mirror and mirror.is_dir():
        with _lock(mirror):
            _git(["worktree", "prune"], cwd=mirror, timeout=30.0)
    return True


def _venv_dir_bytes(path: Path) -> int:
    total = 0
    if not path.exists():
        return 0
    for root, _dirs, files in os.walk(path, followlinks=False):
        for name in files:
            try:
                total += (Path(root) / name).lstat().st_size
            except OSError:
                pass
    return total


def _evict_venvs_to_cap(venv_root: Path, cap_bytes: int, now: float) -> int:
    """Remove least-recently-used complete venvs until under cap_bytes. Incomplete envs go first."""
    if cap_bytes <= 0 or not venv_root.is_dir():
        return 0
    entries: list[tuple[int, float, Path]] = []  # (prio, mtime, path); prio 0 = incomplete first
    total = 0
    for path in venv_root.iterdir():
        if not path.is_dir():
            continue
        size = _venv_dir_bytes(path)
        total += size
        marker = path / ".dgxq-ok"
        try:
            mtime = marker.stat().st_mtime if marker.exists() else path.stat().st_mtime
        except OSError:
            mtime = 0.0
        prio = 0 if not marker.exists() else 1
        entries.append((prio, mtime, path))
    if total <= cap_bytes:
        return 0
    entries.sort(key=lambda item: (item[0], item[1]))  # incomplete first, then oldest mtime
    removed = 0
    for _prio, _mtime, path in entries:
        if total <= cap_bytes:
            break
        size = _venv_dir_bytes(path)
        with _lock(path):
            shutil.rmtree(path, ignore_errors=True)
        total -= size
        removed += 1
    return removed


def sweep(home, store, now: float | None = None) -> dict:
    """Delete worktrees of jobs that ended more than DGXQ_WORKTREE_TTL_S ago (default 2 days), worktrees whose job no
    longer exists, and venvs unused for DGXQ_VENV_TTL_S (default 7 days). A running job's worktree is never touched."""
    now = time.time() if now is None else now
    home = Path(home)
    ttl = _float_env("DGXQ_WORKTREE_TTL_S", 2 * 86400)
    venv_ttl = _float_env("DGXQ_VENV_TTL_S", 7 * 86400)
    report = {"worktrees_removed": 0, "venvs_removed": 0}
    report["staging_removed"] = staging.sweep(home, store, ttl, now)
    report["local_refs_removed"] = prune_local_refs(home, store, now, _float_env("DGXQ_LOCAL_MIRROR_TTL_S", 2 * 86400))
    work_root = home / "work"
    if work_root.is_dir():
        for path in work_root.iterdir():
            if not path.name.isdigit():
                continue
            job = store.get(int(path.name))
            if job is not None and job["state"] in ("queued", "running"):
                continue
            try:
                ended = (job or {}).get("ended_at") or path.stat().st_mtime
            except FileNotFoundError:
                continue
            if now - ended > ttl and remove_work(home, int(path.name)):
                report["worktrees_removed"] += 1
        cap_mb = _float_env("DGXQ_WORK_MAX_MB", 512)
        if cap_mb > 0:
            report["worktrees_evicted"] = _evict_to_cap(home, store, work_root, cap_mb * 1024 * 1024)
            report["worktrees_removed"] += report["worktrees_evicted"]
    venv_root = home / "venvs"
    if venv_root.is_dir():
        for path in venv_root.iterdir():
            if not path.is_dir():
                continue
            with _lock(path):
                marker = path / ".dgxq-ok"
                try:
                    if marker.exists() and now - marker.stat().st_mtime > venv_ttl:
                        shutil.rmtree(path, ignore_errors=True)
                        report["venvs_removed"] += 1
                    elif not marker.exists() and now - path.stat().st_mtime > 3600:
                        shutil.rmtree(path, ignore_errors=True)
                        report["venvs_removed"] += 1
                except FileNotFoundError:
                    pass
        cap_mb = _float_env("DGXQ_VENVS_MAX_MB", 4096.0)
        if cap_mb > 0:
            evicted = _evict_venvs_to_cap(venv_root, int(cap_mb * 1024 * 1024), now)
            report["venvs_evicted"] = evicted
            report["venvs_removed"] += evicted
    return report
