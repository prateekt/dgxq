"""HTTP keep-alive client, target/auth resolution, exit codes, and shared CLI helpers."""

from __future__ import annotations

import argparse
import getpass
import http.client
import json
import os
import re
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path
from urllib.parse import urlparse

from .. import common

DEFAULT_URL = "http://127.0.0.1:7878"
FORWARD_ENV = ("PATH", "VIRTUAL_ENV", "CONDA_PREFIX", "CONDA_DEFAULT_ENV", "LD_LIBRARY_PATH",
               "PYTHONPATH", "HF_HOME", "CUDA_VISIBLE_DEVICES", "OLLAMA_HOST")

# Exit codes. Job results use 0 (done), 1 (failed), 124 (timed out), 125 (lost), 130 (cancelled); the rest are
# client and daemon conditions, using the sysexits.h meanings where one fits.
EX_USAGE = 2
EX_NOINPUT = 66     # no such job, session, or path
EX_UNAVAILABLE = 69  # daemon unreachable
EX_SOFTWARE = 70    # daemon error
EX_TEMPFAIL = 75    # rate limited or quota reached: try again later
EX_NOPERM = 77      # token missing, wrong, or not allowed for this action
EX_CONFIG = 78      # the daemon is older than this client and cannot honor what was asked


class _Transient(Exception):
    pass


_pool = threading.local()


def _active_target() -> str | None:
    pkg = sys.modules.get("dgxq.cli")
    return getattr(pkg, "ACTIVE_TARGET", None) if pkg is not None else None


def config_dir() -> Path:
    return Path(os.environ.get("DGXQ_CONFIG_DIR") or Path.home() / ".config" / "dgxq")


def die(message: str, code: int = 2) -> "None":
    print(f"dgxq: {message}", file=sys.stderr)
    raise SystemExit(code)


def _target_entry() -> dict | None:
    target = _active_target()
    if not target:
        return None
    from .. import targets
    try:
        return targets.resolve(config_dir(), target)
    except targets.TargetError as exc:
        die(str(exc), EX_USAGE)


def base_url() -> str:
    entry = _target_entry()
    if entry:
        return entry["url"]
    if os.environ.get("DGXQ_URL"):
        return os.environ["DGXQ_URL"].rstrip("/")
    path = config_dir() / "url"
    if path.exists():
        return path.read_text().strip().rstrip("/")
    return DEFAULT_URL


def base_url_safe() -> str:
    try:
        return base_url()
    except SystemExit:
        return "?"


def is_local(url: str) -> bool:
    host = urlparse(url).hostname or ""
    return host in ("127.0.0.1", "localhost", "::1")


def token() -> str:
    """Where the token comes from, first match wins: a named target's own token file/var or Keychain entry, then
    DGXQ_TOKEN, the default Keychain entry (`dgxq login`), then DGXQ_TOKEN_FILE / default token file. Never printed."""
    from .. import keychain
    entry = _target_entry()
    if entry:
        from .. import targets
        if entry.get("token_file") or entry.get("token_env"):
            try:
                return targets.token_for(entry)
            except targets.TargetError as exc:
                die(f"target {_active_target()}: {exc}", EX_NOPERM)
        if os.environ.get("DGXQ_TOKEN"):
            return os.environ["DGXQ_TOKEN"].strip()
        stored = keychain.get(_active_target() or "default")
        if stored:
            return stored
        die(f"target {_active_target()}: no token. Run `dgxq --target {_active_target()} login` or give the target "
            "a token file", EX_NOPERM)
    if os.environ.get("DGXQ_TOKEN"):
        return os.environ["DGXQ_TOKEN"].strip()
    if not os.environ.get("DGXQ_TOKEN_FILE"):
        stored = keychain.get("default")
        if stored:
            return stored
    path = Path(os.environ.get("DGXQ_TOKEN_FILE") or config_dir() / "token")
    if not path.exists():
        die(f"no token: set DGXQ_TOKEN, run `dgxq login`, or create {path}", EX_NOPERM)
    return path.read_text().strip()


def _conn_pool() -> dict:
    conns = getattr(_pool, "conns", None)
    if conns is None:
        conns = {}
        _pool.conns = conns
    return conns


def _open_conn(scheme: str, host: str, port: int | None, timeout: float):
    if scheme == "https":
        return http.client.HTTPSConnection(host, port, timeout=timeout)
    return http.client.HTTPConnection(host, port, timeout=timeout)


def _close_pooled(key) -> None:
    conn = _conn_pool().pop(key, None)
    if conn is not None:
        try:
            conn.close()
        except Exception:
            pass


def _http_exchange(url_base: str, method: str, path: str, body: dict | None, tok: str,
                   timeout: float) -> tuple[int, bytes]:
    parsed = urlparse(url_base)
    scheme = parsed.scheme or "http"
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or (443 if scheme == "https" else 80)
    full_path = parsed.path.rstrip("/") + path
    payload = json.dumps(body).encode() if body is not None else None
    headers = {
        "Authorization": f"Bearer {tok}",
        "Content-Type": "application/json",
        "Connection": "keep-alive",
    }
    act = default_actor()
    if act:
        headers["X-DGXQ-Actor"] = act
    key = (scheme, host, port)
    conns = _conn_pool()

    for attempt in range(2):
        reused = key in conns
        conn = conns.get(key)
        if conn is None:
            conn = _open_conn(scheme, host, port, timeout)
            conns[key] = conn
        else:
            conn.timeout = timeout
            if conn.sock is not None:
                try:
                    conn.sock.settimeout(timeout)
                except OSError:
                    pass
        try:
            conn.request(method, full_path, body=payload, headers=headers)
            resp = conn.getresponse()
            raw = resp.read()
            status = resp.status
            if resp.will_close or status >= 500:
                _close_pooled(key)
            return status, raw
        except (http.client.RemoteDisconnected, http.client.BadStatusLine, http.client.IncompleteRead,
                ConnectionResetError, BrokenPipeError) as exc:
            _close_pooled(key)
            # Only retry a broken pooled keep-alive socket when re-sending is safe (GET/idempotent).
            if reused and attempt == 0 and repeat_is_harmless(method, path, body):
                continue
            raise _Transient(f"cannot reach {url_base}: {exc}") from None
        except (http.client.HTTPException, OSError) as exc:
            _close_pooled(key)
            raise _Transient(f"cannot reach {url_base}: {exc}") from None
    raise _Transient(f"cannot reach {url_base}")  # pragma: no cover


def _request_once(method: str, path: str, body: dict | None, timeout: float = 60.0) -> dict:
    url_base = call_base_url()
    tok = call_token()
    status, raw = _http_exchange(url_base, method, path, body, tok, timeout)
    if 200 <= status < 300:
        try:
            return json.loads(raw.decode("utf-8"))
        except (ValueError, UnicodeDecodeError) as exc:
            raise _Transient(f"{method} {path}: invalid JSON from {url_base}: {exc}") from None
    try:
        detail = json.loads(raw.decode("utf-8", errors="replace")).get("error", "")
    except Exception:
        detail = ""
    if status in (502, 503, 504):
        raise _Transient(f"HTTP {status} {detail}".strip())
    if status == 404:
        is_resource_path = bool(re.match(r"^/v1/(jobs|sessions)/\d+", path))
        if not is_resource_path and (not detail or detail == "not found"):
            die(f"{method} {path}: the daemon at {url_base} does not have this endpoint, so it is older than this "
                "client (`dgxq status` shows its version). Tell the user the DGX queue needs its rollout.",
                EX_CONFIG)
        die(f"{method} {path}: HTTP 404 {detail}".strip(), EX_NOINPUT)
    code = {401: EX_NOPERM, 403: EX_NOPERM, 429: EX_TEMPFAIL}.get(
        status, EX_SOFTWARE if status >= 500 else EX_USAGE)
    die(f"{method} {path}: HTTP {status} {detail}".strip(), code)


# Amend fields that set a value outright. Sending one twice leaves the job as it was after the first, so a lost reply
# can be retried. extend_by and bump are relative: a retry would add the time or the priority step twice.
_ABSOLUTE_AMEND = frozenset({"timeout", "priority", "max_wait", "reason", "force"})


def repeat_is_harmless(method: str, path: str, body: dict | None) -> bool:
    """True when sending this request again cannot change the outcome of the first."""
    if method == "GET" or path.endswith(("/heartbeat", "/cancel")):
        return True
    if (body or {}).get("idem_key"):
        return True
    if path.endswith("/amend") and body:
        return set(body) <= _ABSOLUTE_AMEND
    return False


def api_raw(path: str, timeout: float = 120.0) -> bytes:
    """A GET whose answer is the file itself, not JSON (artifact pulls). Retries transient network/502-504 errors."""
    retries = max(0, int(os.environ.get("DGXQ_RETRIES", "3")))
    attempt = 0
    while True:
        try:
            status, raw = _http_exchange(call_base_url(), "GET", path, None, call_token(), timeout)
            if 200 <= status < 300:
                return raw
            try:
                detail = json.loads(raw.decode("utf-8", errors="replace")).get("error", "")
            except Exception:
                detail = ""
            if status in (502, 503, 504):
                raise _Transient(f"GET {path}: HTTP {status} {detail}".strip())
            code = {401: EX_NOPERM, 403: EX_NOPERM, 404: EX_NOINPUT, 413: EX_USAGE}.get(status, EX_UNAVAILABLE)
            die(f"GET {path}: HTTP {status} {detail}".strip(), code)
        except _Transient as exc:
            if attempt >= retries:
                die(str(exc), EX_UNAVAILABLE)
            time.sleep(0.5 * (2 ** attempt))
            attempt += 1


def api(method: str, path: str, body: dict | None = None, timeout: float = 60.0) -> dict:
    """One API call. Transient failures (daemon down, 502-504) are retried with backoff when the call is safe to
    repeat: reads, heartbeats, cancels, submits that carry an idempotency key, and amends that only set absolute
    values. DGXQ_RETRIES sets the attempts."""
    retries = max(0, int(os.environ.get("DGXQ_RETRIES", "3")))
    safe = repeat_is_harmless(method, path, body)
    pkg = sys.modules.get("dgxq.cli")
    req_fn = getattr(pkg, "_request_once", _request_once) if pkg is not None else _request_once
    attempt = 0
    while True:
        try:
            if req_fn is _request_once:
                return _request_once(method, path, body, timeout=timeout)
            return req_fn(method, path, body)
        except _Transient as exc:
            if not safe or attempt >= retries:
                die(str(exc), EX_UNAVAILABLE)
            time.sleep(0.5 * (2 ** attempt))
            attempt += 1


def duration(seconds: float | None) -> str:
    return common.format_duration(seconds)


def parse_duration(text: str) -> float:
    """'45s', '90m', '3h', '2d' in seconds. A bare number is minutes."""
    if not re.fullmatch(r"\s*\d+(?:\.\d+)?\s*[smhd]?\s*", text or ""):
        raise argparse.ArgumentTypeError(f"expected a duration like 45s, 90m, 3h or 2d, got {text!r}")
    try:
        return common.parse_duration(text, default_unit="m", allow_zero=False)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from None


def held_text(job: dict) -> str:
    """` HELD until released: reason (2h10m left)` for a held session, else nothing."""
    spec = job.get("session") or {}
    if not spec.get("hold"):
        return ""
    left = ((job.get("metrics") or {}).get("session") or {}).get("ttl_left_s")
    tail = f", {duration(left)} left" if left is not None else ""
    return f" HELD until released ({spec.get('reason') or 'no reason'}{tail})"


def limit_text(job: dict) -> str:
    """` limit 7h00m, 4h46m left` for a running job with a time limit, with a pointer to `dgxq extend` when the job is
    on course to run past it. Empty for a job with no limit."""
    left = job.get("timeout_remaining_s")
    if left is None or not job.get("timeout_s"):
        return ""
    text = f" limit {duration(job['timeout_s'])}, {duration(left)} left"
    if job.get("timeout_at_risk"):
        text += f" - at this pace it will not finish in time: dgxq extend {job['id']} --by 2h"
    return text


def teardown_note(job: dict) -> str | None:
    """One sentence on the containers dgxq removed when this job ended, so an agent learns what it can no longer
    reach. None when nothing was removed."""
    removed = (((job.get("metrics") or {}).get("reaper")) or {}).get("removed") or []
    if not removed:
        return None
    names = ", ".join(removed[:6]) + (f" and {len(removed) - 6} more" if len(removed) > 6 else "")
    return (f"removed {len(removed)} container(s) this job started ({names}); what was inside them is gone. Their logs "
            f"and any --collect files are saved: `dgxq artifacts {job['id']}`. To keep a stack across steps, hold "
            "a session: `dgxq session start --hold --reason TEXT`")


def print_notes(response: dict) -> None:
    """The daemon's advice on a submitted job, on stderr so JSON output stays clean."""
    for note in response.get("notes") or []:
        print(f"dgxq: note: {note}", file=sys.stderr)


def describe(job: dict) -> str:
    who = f"{job.get('project') or '-'}/{job.get('owner') or '-'}"
    extra = " timed" if job.get("timed") else ""
    kind = job.get("kind") or "gpu"
    kind_tag = "" if kind == "gpu" else f" [{kind}]"
    fallback = job["argv"][0] if job.get("argv") else ("session" if job.get("session") else "job")
    return (f"#{job['id']} {job.get('label') or fallback}{kind_tag}"
            f" ({who}, prio {job['priority']}{extra}){held_text(job)}")


def exit_code_for(job: dict) -> int:
    state = job["state"]
    if state == "done":
        return 0
    if state == "cancelled":
        return 130
    if state == "lost":
        return 125
    if str(job.get("reason") or "").startswith("timeout"):
        return 124
    code = job.get("exit_code")
    if code is None:
        return 1
    return 128 - code if code < 0 else code or 1


def workspace_project(checkout: dict) -> str:
    from .. import workspace
    return workspace.default_project(checkout)


def default_owner() -> str:
    return os.environ.get("DGXQ_OWNER") or f"{getpass.getuser()}@{socket.gethostname()}"


def default_actor() -> str | None:
    raw = (os.environ.get("DGXQ_ACTOR") or "").replace("\0", "").strip()[:120]
    return raw or None


def default_project(cwd: str) -> str:
    try:
        top = subprocess.run(["git", "-C", cwd, "rev-parse", "--show-toplevel"],
                             capture_output=True, text=True, timeout=5).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        top = ""
    return os.path.basename(top or cwd) or "unknown"


def call_base_url() -> str:
    pkg = sys.modules.get("dgxq.cli")
    fn = getattr(pkg, "base_url", base_url) if pkg is not None else base_url
    return fn()


def call_token() -> str:
    pkg = sys.modules.get("dgxq.cli")
    fn = getattr(pkg, "token", token) if pkg is not None else token
    return fn()


def call_api(method: str, path: str, body: dict | None = None, timeout: float = 60.0) -> dict:
    pkg = sys.modules.get("dgxq.cli")
    fn = getattr(pkg, "api", api) if pkg is not None else api
    if fn is api:
        return api(method, path, body, timeout=timeout)
    return fn(method, path, body)


def require_capabilities(needs: dict) -> None:
    """Refuse, before anything is queued, a flag the daemon would silently ignore."""
    if not needs:
        return
    daemon = call_api("GET", "/v1/status")["daemon"]
    have = set(daemon.get("capabilities") or [])
    missing = sorted({flag for cap, flag in needs.items() if cap not in have})
    if missing:
        die(f"the daemon at {call_base_url()} is dgxq {daemon.get('version', 'unknown')} and does not support "
            f"{', '.join(missing)}. An older daemon ignores these flags and would run the job without what they "
            "promise (for --bench: no isolation and no power sampling, so the number would not be a valid "
            "benchmark). Nothing was queued. Tell the user the DGX queue needs its rollout.", EX_CONFIG)


def resolve_workspace_and_stack(args, *, local: bool, checkout_local: dict | None = None
                                ) -> tuple[dict | None, dict | None, str | None, dict]:
    """Shared --checkout / --requirements / --needs-stack / --cwd / --env resolution for submit & session start.
    checkout_local is the record of a --checkout-local upload, when there is one."""
    checkout = None
    if args.requirements and not args.checkout and checkout_local is None:
        die("--requirements names a file inside a --checkout")
    if checkout_local is not None:
        from .. import workspace
        try:
            workspace.check_subdir(args.cwd)
        except ValueError as exc:
            die(str(exc))
        checkout = checkout_local
    elif args.checkout:
        from .. import workspace
        try:
            checkout = workspace.parse_spec(args.checkout)
            workspace.check_subdir(args.cwd)
        except ValueError as exc:
            die(str(exc))
        here = os.path.expanduser(checkout["repo"])
        if local and "://" not in here and ":" not in here and os.path.isdir(here):
            checkout["repo"] = os.path.abspath(here)

    stack = None
    if args.needs_stack:
        if not args.stack_project:
            die("--needs-stack needs --stack-project NAME, the compose project to bring up")
        wait = args.stack_wait if args.stack_wait is not None else 300.0  # None: a preset did not fill it
        stack = {"file": args.needs_stack, "project": args.stack_project, "wait": wait,
                 "recreate": bool(getattr(args, "stack_recreate", False)),
                 "allow_partial": bool(getattr(args, "allow_partial_stack", False)),
                 "build": bool(getattr(args, "stack_build", False))}
        if getattr(args, "stack_env_file", None):
            stack["env_file"] = args.stack_env_file
    elif args.stack_project:
        die("--stack-project goes with --needs-stack FILE")
    elif getattr(args, "stack_env_file", None):
        die("--stack-env-file goes with --needs-stack FILE")
    elif (getattr(args, "stack_recreate", False) or getattr(args, "allow_partial_stack", False)
          or getattr(args, "stack_build", False)):
        die("--stack-recreate / --allow-partial-stack / --stack-build go with --needs-stack FILE")

    cwd = args.cwd if checkout else (args.cwd or (os.getcwd() if local else None))
    # Relative cwd (especially ".") resolves against the daemon, not the laptop — absolutize on submit.
    if cwd and not checkout and not os.path.isabs(os.path.expanduser(cwd)):
        cwd = os.path.abspath(os.path.expanduser(cwd))
    env = {k: os.environ[k] for k in FORWARD_ENV if k in os.environ} if local else {}
    for item in args.env or []:
        key, sep, value = item.partition("=")
        if not sep:
            die(f"bad -e value {item!r}, expected KEY=VALUE")
        env[key] = value
    return checkout, stack, cwd, env
