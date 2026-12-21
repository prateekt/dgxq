"""dgxq daemon: HTTP API over the job store, plus the single-slot worker."""

from __future__ import annotations

import hmac
import json
import math
import os
import re
import secrets
import signal
import socket
import stat
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlparse

from . import CAPABILITIES, __version__, build_sha
from .store import TERMINAL, Store
from . import (amend, auth, authlimit, capture, disk, docker, durable, ergonomics, models, notify, ollama, preflight,
               reaper, reservations, sdnotify, sessions, stacks, staging, usage, webhook, workspace)
from .recovery import open_store
from .reaper import Janitor
from .worker import Worker, log

MAX_BODY = 1 << 20
ARTIFACT_RAW_MAX = 64 << 20  # a file pulled with `dgxq artifacts --pull`
ARTIFACT_STREAM_CHUNK = 64 << 10
KINDS = ("gpu", "bench", "light")
MAX_LOG_CHUNK = 1 << 20
MAX_LIMIT = 1000
MAX_HTTP_THREADS = 64
HTTP_SOCKET_TIMEOUT_S = 30.0
HTTP_KEEPALIVE_TIMEOUT_S = 5.0
MAX_ARGV = 1000
MAX_ENV_VARS = 500
TERM_GRACE_FOR_STOP = 25
ENV_KEY = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _reject_non_finite(token: str):
    raise ValueError(f"non-finite JSON constant not allowed: {token}")


def _is_finite_number(value) -> bool:
    return not isinstance(value, bool) and isinstance(value, (int, float)) and math.isfinite(float(value))


def _clamp_limit(raw, default: int, maximum: int = MAX_LIMIT) -> int:
    value = int(raw) if raw is not None else default
    if value < 1:
        raise ValueError("limit must be at least 1")
    return min(value, maximum)


_SECRET_IN_REASON = re.compile(r"(?i)\b(bearer|token|passphrase|password|secret|api[_-]?key)(\s*[=:]\s*|\s+)\S+")
_SECRET_ENV_KEY = re.compile(
    r"(?i)(?:^|_)(?:TOKEN|SECRET|PASSWORD|PASSWD|PASS|KEY|AUTH|COOKIE|CREDENTIAL|CREDS|PRIVATE|BEARER|PAT|DSN)(?:$|_)"
)
_URL_CREDS = re.compile(r"://[^/\s:@]+:[^/\s@]+@")

# Canonical partition of every field returned by validate_submission(). A unit test asserts completeness so no
# newly added submit flag can ever be silently dropped by `dgxq retry`.
RETRYABLE_FIELDS = frozenset({
    "argv", "cwd", "timeout", "priority", "timed", "kind", "crash_loop_guard", "allow_noisy",
    "bench_wait", "bench_cool_below_c", "expect_count", "require_inputs", "require_manifest",
    "stall_timeout", "lease_s", "max_wait", "keep_warm", "checkout", "requirements", "stack",
    "bench_fail_fast", "collect", "notify", "resumable", "max_attempts", "project", "label",
    "model", "ollama_url", "bakeoff", "keep_model",
    "mem_floor_mb", "run_mem_floor_mb", "stack_mem_floor_mb", "max_mem_mb",
})
NON_RETRYABLE_FIELDS = frozenset({
    "env", "owner", "actor", "idem_key", "check_only", "after_ids", "after_any_ids", "session",
    "retry_of", "_files", "submit_spec", "override_breaker", "strict_after",
})


def _is_secret_env(key: str, value: str) -> bool:
    return bool(_SECRET_ENV_KEY.search(key or "") or _URL_CREDS.search(value or ""))


def _build_submit_spec(clean: dict) -> dict:
    """Persist all submitted flags (without raw env values) on the job record for inspection and lossless retry."""
    spec = {k: clean[k] for k in sorted(RETRYABLE_FIELDS) if k in clean and clean[k] is not None}
    if clean.get("after_ids"):
        spec["after_ids"] = list(clean["after_ids"])
    if clean.get("after_any_ids"):
        spec["after_any_ids"] = list(clean["after_any_ids"])
    if clean.get("strict_after"):
        spec["strict_after"] = True
    env = clean.get("env") or {}
    if env:
        spec["env_names"] = sorted(env)
        spec["secret_env_names"] = sorted(k for k, v in env.items() if _is_secret_env(k, v))
    return spec


def _audit_reason(payload) -> str | None:
    """Why a request was refused, for audit.jsonl: the error sentence, one line, with anything that looks like a
    credential replaced. Only refusals (4xx) carry a reason; successes are not described."""
    error = payload.get("error") if isinstance(payload, dict) else None
    if not isinstance(error, str) or not error:
        return None
    text = " ".join(error.split())
    text = _SECRET_IN_REASON.sub(lambda m: f"{m.group(1)}{m.group(2)}<redacted>", text)
    return text[:300]


def _redact_job(job: dict | None) -> dict | None:
    """Never return raw job env values over HTTP; keep sorted variable names."""
    if job is None:
        return None
    out = dict(job)
    raw_env = out.get("env")
    if isinstance(raw_env, dict):
        out["env_names"] = sorted(raw_env)
        out["secret_env_names"] = sorted(k for k, v in raw_env.items() if _is_secret_env(k, v))
        out["env"] = {k: "<redacted>" for k in raw_env}
    return out


def _redact_step(step: dict | None) -> dict | None:
    if step is None:
        return None
    out = dict(step)
    raw_env = out.get("env")
    if isinstance(raw_env, dict):
        out["env_names"] = sorted(raw_env)
        out["env"] = {k: "<redacted>" for k in raw_env}
    return out


def home_dir() -> Path:
    return Path(os.environ.get("DGXQ_HOME") or Path.home() / ".local" / "state" / "dgxq")


def token_path() -> Path:
    return Path(os.environ.get("DGXQ_TOKEN_FILE") or Path.home() / ".config" / "dgxq" / "token")


def load_or_create_token() -> str:
    path = token_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:
        pass
    else:
        with os.fdopen(fd, "w") as handle:
            handle.write(secrets.token_hex(32) + "\n")
    try:
        mode = stat.S_IMODE(path.stat().st_mode)
        if mode & 0o077:
            log(f"warning: token file {path} has permissions {oct(mode)}; tightening to 0o600")
            os.chmod(path, 0o600)
    except OSError:
        pass
    token = path.read_text().strip()
    if not token:
        raise RuntimeError(f"token file {path} is empty; refusing to start with an empty admin token")
    return token


class _ProbeCache:
    """Short-TTL singleflight-coalesced cache for expensive hardware/Docker/Ollama probes."""

    def __init__(self):
        self._lock = threading.Lock()
        self._entries: dict[str, tuple[float, object]] = {}
        self._inflight: dict[str, threading.Event] = {}

    def get_or_compute(self, key: str, fn):
        ttl = _env("DGXQ_PROBE_CACHE_S", 1.5)
        if ttl <= 0:
            return fn()
        while True:
            now = time.monotonic()
            with self._lock:
                hit = self._entries.get(key)
                if hit is not None and now - hit[0] < ttl:
                    return hit[1]
                waiter = self._inflight.get(key)
                if waiter is None:
                    waiter = threading.Event()
                    self._inflight[key] = waiter
                    owner = True
                else:
                    owner = False
            if not owner:
                waiter.wait(timeout=30.0)
                continue
            try:
                value = fn()
                with self._lock:
                    self._entries[key] = (time.monotonic(), value)
                return value
            finally:
                with self._lock:
                    self._inflight.pop(key, None)
                    waiter.set()

    def clear(self) -> None:
        with self._lock:
            self._entries.clear()


class Context:
    def __init__(self, store: Store, worker: Worker, token: str, bind: list[str], janitor=None, home=None):
        self.store = store
        self.worker = worker
        self.token = token
        self.bind = bind
        self.janitor = janitor
        self.home = home
        self.started_at = time.time()
        self.probes = _ProbeCache()
        self.auth_failures = authlimit.FailureWindow()
        self._restart_state: dict[str, dict] = {}


class DGXQServer(ThreadingHTTPServer):
    """Typed ThreadingHTTPServer with bounded request threads and keep-alive backpressure."""

    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 64

    def __init__(self, server_address, handler_cls, ctx: Context, max_threads: int = MAX_HTTP_THREADS):
        self.ctx = ctx
        self._max_threads = max(4, int(max_threads))
        self._sem = threading.BoundedSemaphore(self._max_threads)
        self._active_lock = threading.Lock()
        self._active_threads = 0
        super().__init__(server_address, handler_cls)

    def is_busy(self) -> bool:
        with self._active_lock:
            return self._active_threads >= max(2, self._max_threads // 2)

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            with self._active_lock:
                self._active_threads = max(0, self._active_threads - 1)
            self._sem.release()

    def process_request(self, request, client_address):
        if not self._sem.acquire(timeout=5.0):
            try:
                request.sendall(b"HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\nContent-Length: 0\r\n\r\n")
            except OSError:
                pass
            self.shutdown_request(request)
            return
        with self._active_lock:
            self._active_threads += 1
        try:
            super().process_request(request, client_address)
        except Exception:
            with self._active_lock:
                self._active_threads = max(0, self._active_threads - 1)
            self._sem.release()
            raise


IDEM_WINDOW_S = 24 * 3600.0


def _env(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, default))
    except ValueError:
        return default


MODEL_OK = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/-]{0,199}$")


def _validate_local(local, files, retry_of, kind: str) -> dict:
    """The record of a --checkout-local upload. The client sends the sizes and digests of its bundle and patch; the
    daemon checks they match the files it received. A retry copies the earlier job's files instead, so it needs none."""
    if not isinstance(local, dict):
        raise ValueError("checkout-local must be an object")
    names = {f["name"]: f for f in files or []}
    if files is None and retry_of is None:
        raise ValueError("checkout-local needs its bundle uploaded with the submit")
    bundle_sha = local.get("bundle_sha256")
    if files is not None:
        bundle = names.get(staging.CHECKOUT_BUNDLE)
        if bundle is None or bundle["sha256"] != bundle_sha:
            raise ValueError("checkout-local: the bundle did not arrive intact (its sha256 does not match)")
    patch_sha = local.get("patch_sha256")
    if patch_sha is not None:
        if files is not None:
            patch = names.get(staging.CHECKOUT_PATCH)
            if patch is None or patch["sha256"] != patch_sha:
                raise ValueError("checkout-local: the patch did not arrive intact (its sha256 does not match)")
        if kind == "bench" and not local.get("allow_dirty"):
            raise ValueError("a bench needs a clean tree: commit the changes, or pass --allow-dirty (the result is "
                             "then marked invalid)")
    if not isinstance(bundle_sha, str) or len(bundle_sha) != 64:
        raise ValueError("checkout-local: the bundle sha256 is missing")
    base = local.get("base_sha")
    if not isinstance(base, str) or not workspace.FULL_SHA_OK.match(base):
        raise ValueError("checkout-local: the base sha is missing")
    out = {"base_sha": base, "bundle_sha256": bundle_sha, "patch_sha256": patch_sha,
           "patch_bytes": int(local.get("patch_bytes") or 0), "allow_dirty": bool(local.get("allow_dirty"))}
    if local.get("shallow"):
        out["shallow"] = True
    return out


def validate_submission(body: dict, admin: bool = True) -> dict:
    session_spec = body.get("session")
    argv = body.get("argv")
    if session_spec is not None and (argv is None or argv == [] or argv == ["dgxq-session"]):
        argv = []
    elif not isinstance(argv, list) or not argv or not all(isinstance(a, str) for a in argv):
        raise ValueError("argv must be a non-empty list of strings")
    if len(argv) > MAX_ARGV or any("\0" in a for a in argv):
        raise ValueError(f"argv must have at most {MAX_ARGV} arguments and contain no NUL bytes")
    env = body.get("env") or {}
    if not isinstance(env, dict) or len(env) > MAX_ENV_VARS or not all(
        isinstance(k, str) and ENV_KEY.match(k) and isinstance(v, str) and "\0" not in v for k, v in env.items()
    ):
        raise ValueError("env must map valid names to strings (without NUL bytes)")
    cwd = body.get("cwd")
    if cwd is not None and (not isinstance(cwd, str) or "\0" in cwd):
        raise ValueError("cwd must be a string without NUL bytes")
    # Relative cwd (esp. ".") resolves against the daemon — refuse unless checkout supplies the tree.
    if cwd and not body.get("checkout") and not Path(os.path.expanduser(cwd)).is_absolute():
        raise ValueError(
            f"cwd must be an absolute path on the Spark (got {cwd!r}; the client absolutizes --cwd)")
    timeout = body.get("timeout")
    if timeout is not None:
        if not _is_finite_number(timeout) or float(timeout) <= 0:
            raise ValueError("timeout must be a positive number of seconds")
        if not admin and float(timeout) > amend.max_timeout_s():
            raise ValueError(
                f"timeout exceeds the per-owner limit ({int(amend.max_timeout_s())}s; DGXQ_MAX_TIMEOUT_S)")
    try:
        raw_priority = body.get("priority")
        if isinstance(raw_priority, bool):
            raise ValueError("priority must be an integer")
        priority = int(raw_priority or 0)
    except (TypeError, ValueError):
        raise ValueError("priority must be an integer") from None
    if priority < amend.MIN_PRIORITY:
        raise ValueError(f"priority cannot be below {amend.MIN_PRIORITY}")
    if not admin and priority > amend.max_priority():
        raise ValueError(
            f"priority exceeds the per-owner limit ({amend.max_priority()}; DGXQ_MAX_PRIORITY)")
    kind = body.get("kind") or "gpu"
    if kind not in KINDS:
        raise ValueError(f"kind must be one of {', '.join(KINDS)}")
    crash_loop_guard = body.get("crash_loop_guard", True)
    if not isinstance(crash_loop_guard, bool):
        raise ValueError("crash_loop_guard must be true or false")
    # A bench is always timed: its power numbers are the point of running it.
    clean = {"argv": argv, "env": env, "cwd": cwd, "timeout": timeout, "priority": priority,
             "timed": bool(body.get("timed")) or kind == "bench", "kind": kind,
             "crash_loop_guard": crash_loop_guard,
             "check_only": bool(body.get("check"))}  # checked again when the job reaches the front of the queue
    allow_noisy = bool(body.get("allow_noisy"))
    if allow_noisy and kind != "bench":
        raise ValueError("allow_noisy only applies to bench jobs")
    clean["allow_noisy"] = allow_noisy
    bench_wait = body.get("bench_wait")
    if bench_wait is not None:
        if kind != "bench":
            raise ValueError("bench_wait only applies to bench jobs")
        if not _is_finite_number(bench_wait) or float(bench_wait) < 0:
            raise ValueError("bench_wait must be a number of seconds, 0 or more")
    clean["bench_wait"] = bench_wait
    bench_cool = body.get("bench_cool_below_c")
    if bench_cool is not None:
        if clean["kind"] != "bench":
            raise ValueError("bench_cool_below_c only applies to bench jobs")
        if not _is_finite_number(bench_cool) or not (20.0 <= float(bench_cool) <= 100.0):
            raise ValueError("bench_cool_below_c must be a temperature in C between 20 and 100")
        bench_cool = float(bench_cool)
    clean["bench_cool_below_c"] = bench_cool
    expect_count = body.get("expect_count")
    if expect_count is not None and (isinstance(expect_count, bool) or not isinstance(expect_count, int)
                                     or expect_count < 0):
        raise ValueError("expect_count must be a whole number, 0 or more")
    clean["expect_count"] = expect_count
    inputs = body.get("require_inputs") or []
    if not isinstance(inputs, list) or not all(isinstance(i, str) and i for i in inputs):
        raise ValueError("require_inputs must be a list of 'path' or 'path:sha256' strings")
    clean["require_inputs"] = inputs
    manifest = body.get("require_manifest")
    if manifest is not None:
        if not isinstance(manifest, dict):
            raise ValueError("require_manifest must be an object with manifest and root")
        mpath, root = manifest.get("manifest"), manifest.get("root") or ""
        if not isinstance(mpath, str) or not mpath or mpath.startswith("-") or "\n" in mpath or "\0" in mpath:
            raise ValueError("require_manifest.manifest must be a path")
        if not isinstance(root, str) or root.startswith("-") or "\n" in root or "\0" in root:
            raise ValueError("require_manifest.root must be a path")
        clean["require_manifest"] = {"manifest": mpath, "root": root}
    stall = body.get("stall_timeout")
    if stall is not None and (not _is_finite_number(stall) or float(stall) <= 0):
        raise ValueError("stall_timeout must be a positive number of seconds")
    if stall is None and clean["kind"] in ("gpu", "bench"):
        # Default stall for exclusive-lane work; DGXQ_DEFAULT_STALL_TIMEOUT_S=0 disables.
        default_stall = float(_env("DGXQ_DEFAULT_STALL_TIMEOUT_S", 40 * 60))
        if default_stall > 0:
            stall = default_stall
    clean["stall_timeout"] = stall
    idem = body.get("idem_key")
    if idem is not None and (not isinstance(idem, str) or not idem or len(idem) > 128):
        raise ValueError("idem_key must be a non-empty string of at most 128 characters")
    clean["idem_key"] = idem
    for key, low in (("lease_s", "lease_s must be a positive number of seconds"),
                     ("max_wait", "max_wait must be a positive number of seconds")):
        value = body.get(key)
        if value is not None and (not _is_finite_number(value) or float(value) <= 0):
            raise ValueError(low)
        clean[key] = value
    clean["lease_s"] = clean["lease_s"] or 0
    after = body.get("after_ids")
    if after is not None and (not isinstance(after, list) or len(after) > 20 or not all(
            isinstance(i, int) and not isinstance(i, bool) and i > 0 for i in after)):
        raise ValueError("after_ids must be a list of up to 20 job ids")
    clean["after_ids"] = after or None
    after_any = body.get("after_any_ids")
    if after_any is not None and (not isinstance(after_any, list) or len(after_any) > 20 or not all(
            isinstance(i, int) and not isinstance(i, bool) and i > 0 for i in after_any)):
        raise ValueError("after_any_ids must be a list of up to 20 job ids")
    clean["after_any_ids"] = after_any or None
    strict_after = bool(body.get("strict_after"))
    if not isinstance(body.get("strict_after", False), bool):
        raise ValueError("strict_after must be true or false")
    clean["strict_after"] = strict_after
    if clean["after_ids"] and clean["kind"] in ("gpu", "bench") and not strict_after:
        raise ValueError(
            "hard --after on a GPU/bench job needs --strict-after (overnight fleets: use --after-any so one "
            "failure does not cancel the chain; pass --strict-after only for an intentional success gate)"
        )
    keep = body.get("keep_warm")
    if keep is not None and (not _is_finite_number(keep) or not 0 <= float(keep) <= 86400):
        raise ValueError("keep_warm must be between 0 and 86400 seconds")
    clean["keep_warm"] = float(keep or 0)
    checkout = body.get("checkout")
    requirements = body.get("requirements")
    retry_of = body.get("retry_of")
    files = body.get("files")
    if files is not None:
        try:
            clean["_files"] = staging.validate_files(files, allow_reserved=isinstance(checkout, dict)
                                                     and checkout.get("local") is not None)
        except staging.StageError as exc:
            raise ValueError(str(exc)) from None
    if checkout is not None:
        if not isinstance(checkout, dict):
            raise ValueError("checkout must be an object with repo and ref or pr")
        local = checkout.get("local")
        checkout = {"repo": checkout.get("repo"), "ref": checkout.get("ref"), "pr": checkout.get("pr")}
        if local is not None:
            checkout["local"] = _validate_local(local, clean.get("_files"), retry_of, clean["kind"])
        workspace.validate(checkout)
        workspace.check_subdir(cwd)
    if requirements is not None:
        if checkout is None:
            raise ValueError("requirements needs a checkout: it names a file inside it")
        if not isinstance(requirements, str) or not requirements or Path(requirements).is_absolute() \
                or ".." in Path(requirements).parts:
            raise ValueError("requirements must be a relative path inside the checkout")
    if checkout is not None:
        clean["checkout"] = checkout
    stack = body.get("stack")
    if stack is not None:
        if not isinstance(stack, dict):
            raise ValueError("stack must be an object with file and project")
        clean["stack"] = stacks.validate(stack, has_checkout=checkout is not None)
    fail_fast = body.get("bench_fail_fast", False)
    if not isinstance(fail_fast, bool):
        raise ValueError("bench_fail_fast must be true or false")
    if fail_fast and (clean["kind"] != "bench" or bench_wait is not None):
        raise ValueError("bench_fail_fast applies to a bench and cannot combine with --bench-wait")
    clean["bench_fail_fast"] = fail_fast
    if session_spec is not None:
        held = isinstance(session_spec, dict) and bool(session_spec.get("hold"))
        if held and clean["kind"] != "light":
            raise ValueError("a held session runs in the no-GPU lane so the rest of the queue keeps moving "
                             "(it cannot combine with --bench or the gpu lane); use a normal session for GPU steps")
        if not held and clean["kind"] != "gpu":
            raise ValueError("a session runs in the gpu lane (cannot combine with --bench or --no-gpu); "
                             "a session that must outlive an hour is a held one: --hold --reason TEXT")
        clean["session"] = sessions.validate_session(session_spec)
    if body.get("collect") is not None:
        clean["collect"] = capture.validate_collect(body["collect"])
    clean["requirements"] = requirements
    want_notify = body.get("notify", False)
    if not isinstance(want_notify, bool):
        raise ValueError("notify must be true or false")
    clean["notify"] = want_notify
    resumable = body.get("resumable", False)
    if not isinstance(resumable, bool):
        raise ValueError("resumable must be true or false")
    max_attempts = body.get("max_attempts")
    if max_attempts is None:
        max_attempts = 3 if resumable else 1
    if isinstance(max_attempts, bool) or not isinstance(max_attempts, int) or not 1 <= max_attempts <= 10:
        raise ValueError("max_attempts must be a whole number from 1 to 10")
    if max_attempts > 1 and not resumable:
        raise ValueError("max_attempts above 1 only applies to resumable jobs")
    if resumable and clean["kind"] == "bench":
        raise ValueError("bench jobs are never resumed: their quiet-box precondition does not survive a restart")
    if resumable and session_spec is not None:
        raise ValueError("sessions cannot be resumable")
    clean["resumable"] = resumable
    clean["max_attempts"] = max_attempts
    retry_of = body.get("retry_of")
    if retry_of is not None and (isinstance(retry_of, bool) or not isinstance(retry_of, int) or retry_of < 1):
        raise ValueError("retry_of must be the id of an earlier job")
    clean["retry_of"] = retry_of
    for key in ("project", "owner", "label", "model", "ollama_url", "actor"):
        value = body.get(key)
        if value is not None and (not isinstance(value, str) or "\0" in value):
            raise ValueError(f"{key} must be a string without NUL bytes")
        if key == "actor" and value is not None:
            value = value.strip()[:120] or None
        clean[key] = value
    force_mem = bool(body.get("force_mem") or body.get("force"))
    for key in ("mem_floor_mb", "run_mem_floor_mb", "stack_mem_floor_mb", "max_mem_mb"):
        val = body.get(key)
        if val is None:
            clean[key] = None
            continue
        if isinstance(val, bool) or not isinstance(val, int) or val < 0:
            raise ValueError(f"{key} must be a whole number of MB (0 or more)")
        if key == "max_mem_mb" and val == 0:
            raise ValueError("max_mem_mb must be a positive number of MB (omit for unlimited)")
        if val > 16 * 1024 * 1024:
            raise ValueError(f"{key} is unreasonably large")
        clean[key] = val
    if clean["run_mem_floor_mb"] is not None:
        min_floor = int(float(_env("DGXQ_RUN_MEM_FLOOR_MIN_MB", 1024) or 0))
        if clean["run_mem_floor_mb"] < min_floor and not (admin and force_mem):
            raise ValueError(
                f"run_mem_floor_mb ({clean['run_mem_floor_mb']}) is below DGXQ_RUN_MEM_FLOOR_MIN_MB "
                f"({min_floor} MB); admin must pass --force to lower it further")
    if clean["max_mem_mb"] is not None:
        hard_max = int(float(_env("DGXQ_HARD_JOB_MEMORY_MAX_MB", 0) or 0))
        if hard_max > 0 and clean["max_mem_mb"] > hard_max and not (admin and force_mem):
            raise ValueError(
                f"max_mem_mb ({clean['max_mem_mb']}) exceeds DGXQ_HARD_JOB_MEMORY_MAX_MB "
                f"({hard_max} MB); admin must pass --force to exceed it")
    if clean["ollama_url"] is not None:
        normalized = clean["ollama_url"].rstrip("/")
        if normalized not in ollama.endpoints():
            raise ValueError("ollama_url must be one of the daemon's configured Ollama endpoints")
        clean["ollama_url"] = normalized
    clean["override_breaker"] = bool(body.get("override_breaker"))
    bakeoff = body.get("bakeoff", False)
    if not isinstance(bakeoff, bool):
        raise ValueError("bakeoff must be true or false")
    clean["bakeoff"] = bakeoff
    keep_model = body.get("keep_model", False)
    if not isinstance(keep_model, bool):
        raise ValueError("keep_model must be true or false")
    clean["keep_model"] = keep_model
    return clean


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "dgxq/" + __version__
    timeout = HTTP_SOCKET_TIMEOUT_S

    def handle_one_request(self) -> None:
        count = getattr(self, "_req_count", 0)
        if count > 0:
            try:
                self.connection.settimeout(HTTP_KEEPALIVE_TIMEOUT_S)
            except OSError:
                pass
        self._req_count = count + 1
        super().handle_one_request()
        if hasattr(self.server, "is_busy") and self.server.is_busy():  # type: ignore[attr-defined]
            self.close_connection = True

    @property
    def ctx(self) -> Context:
        return self.server.ctx  # type: ignore[attr-defined]

    def log_message(self, fmt, *args):  # keep the journal quiet
        pass

    def _valid_dashboard_host(self) -> bool:
        host_hdr = (self.headers.get("Host") or "").strip().lower()
        if not host_hdr:
            return True
        # Strip optional :port (handling IPv6 [::1]:port)
        if host_hdr.startswith("["):
            host = host_hdr.split("]", 1)[0].lstrip("[")
        else:
            host = host_hdr.split(":", 1)[0]
        allowed = {"127.0.0.1", "localhost", "::1", socket.gethostname().lower()}
        allowed.update(b.lower() for b in (self.ctx.bind or []))
        return host in allowed or host.endswith(".ts.net")

    def send_json(self, code: int, payload, headers: dict | None = None) -> None:
        if getattr(self, "_method", "GET") != "GET" and not getattr(self, "_body_read", False):
            # Drain unread request body so HTTP/1.1 keep-alive connections stay framed cleanly.
            raw_len = self.headers.get("Content-Length")
            try:
                length = int(raw_len) if raw_len is not None else 0
            except ValueError:
                length = -1
            if 0 < length <= MAX_BODY:
                try:
                    self.rfile.read(length)
                except OSError:
                    self.close_connection = True
            elif length != 0:
                self.close_connection = True
            self._body_read = True
        body = json.dumps(payload, allow_nan=False).encode()
        if getattr(self, "_method", "GET") != "GET" and self.ctx.home is not None:
            # Written before the reply, so a client that has its answer can rely on the audit line being there.
            # Unauthenticated 401s and rate-limited 429s are audited without fsync so floods cannot DoS disk I/O.
            who, _admin = self.who()
            line = {"ts": time.time(), "who": who, "method": self._method, "path": self.path, "status": code}
            req_actor = getattr(self, "_actor", None) or self.actor()
            if req_actor:
                line["actor"] = req_actor
            if 400 <= code < 500 and code != 401:  # a refusal says why; a 401 says nothing about the caller's input
                reason = _audit_reason(payload)
                if reason:
                    line["reason"] = reason
            durable.append_jsonl(Path(self.ctx.home) / "audit.jsonl", line, sync=(code not in (401, 429)))
        if getattr(self, "_method", "GET") != "GET" and code < 400 and hasattr(self.ctx, "probes"):
            if not self.path.rstrip("/").endswith("/heartbeat"):
                self.ctx.probes.clear()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Cache-Control", "no-store")
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(body)

    def authorized(self) -> bool:
        header = self.headers.get("Authorization", "")
        supplied = header[7:] if header.startswith("Bearer ") else ""
        if not supplied:
            return False
        if self.ctx.token and hmac.compare_digest(supplied.encode(), self.ctx.token.encode()):
            self._who = ("admin", True)
            return True
        name = auth.identify(self.ctx.home, supplied)
        if name:
            self._who = (name, False)
            return True
        return False

    def who(self) -> tuple[str, bool]:
        return self._who or ("unauthenticated", False)

    def actor(self, body: dict | None = None) -> str | None:
        raw = None
        if isinstance(body, dict) and body.get("actor") is not None:
            raw = body.get("actor")
        if raw is None:
            raw = self.headers.get("X-DGXQ-Actor")
        if not isinstance(raw, str):
            return None
        cleaned = raw.replace("\0", "").strip()[:120]
        if cleaned:
            self._actor = cleaned
        return cleaned or None

    def _disk_summary(self, store) -> dict:
        report = disk.usage_report(self.ctx.home or home_dir(), store)
        return {
            "free_mb": report.get("free_mb"),
            "jobs_mb": report["parts_mb"].get("jobs_mb"),
            "staging_mb": report["parts_mb"].get("staging_mb"),
            "venvs_mb": report["parts_mb"].get("venvs_mb"),
            "grace_h": disk.artifact_grace_s() / 3600.0,
            "retention_days": disk.log_retention_days(),
            "jobs_max_mb": disk.jobs_max_mb(),
            "pressure": report.get("pressure"),
            "warning": ("data on the Spark can be deleted; pull or return what you need, "
                        "then dgxq forget your finished jobs"),
        }

    def _stage(self, store, home, body: dict, files) -> dict | None:
        """Store the files this submit brings, or copy an earlier job's files for a retry. Points a checkout-local
        upload at its staging directory. The returned record is kept on the job."""
        who_name, admin = self.who()
        if body.get("retry_of") is not None and not admin:
            old = store.get(body["retry_of"])
            if old is not None and old.get("owner") != who_name:
                raise PermissionError(
                    f"job {body['retry_of']} belongs to {old.get('owner') or 'admin'}; cannot retry another owner's job")
        staged = staging.write(home, files) if files else None
        try:
            if staged is None and body.get("retry_of") is not None:
                old = store.get(body["retry_of"])
                if old and old.get("staged"):
                    staged = staging.copy(home, old["staged"])
            local = (body.get("checkout") or {}).get("local") if isinstance(body.get("checkout"), dict) else None
            if local is not None:
                if staged is None:
                    raise staging.StageError("checkout-local: the uploaded files for this checkout are missing")
                local["dir"] = staged["dir"]
        except Exception:
            staging.discard(home, staged)
            raise
        return staged

    def submit_job(self, body: dict, notes: list | None = None, max_held_sessions: int | None = None) -> None:
        """Idempotent, quota- and rate-limited submission. The same idem_key from the same owner returns the job it
        already made, so a retried request cannot queue a duplicate."""
        from . import breaker as _breaker
        store = self.ctx.store
        home = self.ctx.worker.home
        owner = body.get("owner")
        override_breaker = bool(body.pop("override_breaker", False))
        quota = int(_env("DGXQ_MAX_QUEUED_PER_OWNER", 50))
        rate = int(_env("DGXQ_MAX_SUBMITS_PER_MIN", 60))
        files = body.pop("_files", None)
        # Operator denylist: always refuse before staging/enqueue (except dry-run).
        if not body.get("dry_run"):
            blk = store.matching_block(body)
            if blk is not None:
                store.add_event(
                    "warn", "submit_blocked",
                    f"blocked submit of '{body.get('label')}' for {owner} (block #{blk['id']}: {blk['reason'][:120]})",
                    {"owner": owner, "actor": body.get("actor"), "label": body.get("label"),
                     "project": body.get("project"), "block_id": blk["id"]})
                return self.send_json(403, {
                    "error": f"blocked by operator: {blk['reason']} (block #{blk['id']})",
                    "block": blk,
                })
        # Persist strict_after in submit_spec before popping (not a DB column).
        body["submit_spec"] = _build_submit_spec(body)
        body.pop("strict_after", None)  # gate already applied in validate_submission; not a DB column
        # Label breaker / inflight / sticky stack: refuse before enqueue so agents do not burn the queue.
        if not body.get("check_only") and not body.get("dry_run"):
            refusal, status = _breaker.refuse_submit(store, body, override=override_breaker)
            if override_breaker and not refusal:
                # Audit successful overrides so digest can flag breaker bypass culture.
                store.add_event(
                    "warn", "override_breaker",
                    f"submit of '{body.get('label')}' for {owner} used --override-breaker",
                    {"owner": owner, "label": body.get("label")})
            if refusal:
                if "breaker" in refusal:
                    store.add_event(
                        "warn", "label_breaker",
                        f"refused submit of '{body.get('label')}' for {owner}: {refusal['breaker']['kind']} "
                        f"x{refusal['breaker']['count']} (last #{refusal['breaker']['last_id']})",
                        {"owner": owner, "label": body.get("label"), **refusal["breaker"]})
                elif "inflight" in refusal:
                    store.add_event(
                        "warn", "label_inflight",
                        f"refused duplicate '{body.get('label')}' for {owner}: "
                        f"#{refusal['inflight']['id']} still {refusal['inflight']['state']}",
                        {"owner": owner, "label": body.get("label"), **refusal["inflight"]})
                elif "stack_broken" in refusal:
                    store.add_event(
                        "warn", "stack_broken_refuse",
                        f"refused submit needing {refusal['stack_broken']['project']}: "
                        f"blocked by #{refusal['stack_broken']['job_id']}",
                        {"owner": owner, "label": body.get("label"), **refusal["stack_broken"]})
                return self.send_json(status, refusal)
        try:
            staged = self._stage(store, home, body, files)
        except PermissionError as exc:
            return self.send_json(403, {"error": str(exc)})
        except staging.StageError as exc:
            return self.send_json(422, {"error": f"staging: {exc}", "problems": [str(exc)]})
        if staged is not None:
            body["staged"] = staged
        try:
            job_id, prior, err_kind = store.submit_checked(
                idem_window_s=IDEM_WINDOW_S, max_queued=quota, rate_limit=rate, rate_window_s=60.0,
                max_held_sessions=max_held_sessions, **body
            )
        except Exception:
            staging.discard(home, staged)
            raise
        if prior is not None or err_kind is not None:
            staging.discard(home, staged)  # nothing was queued with these files
        if prior is not None:
            return self.send_json(200, {**_redact_job(prior), "replayed": True})
        extra = {"notes": notes} if notes else {}
        if err_kind == "hold_limit":
            return self.send_json(429, {"error": (
                f"{owner or 'anon'} already holds {max_held_sessions} session(s); release one with "
                f"`dgxq session end ID` before holding another (DGXQ_SESSION_HOLD_MAX_ACTIVE)")})
        if err_kind == "quota":
            return self.send_json(429, {"error": f"owner {owner or 'anon'} reached queued quota; quota is {quota}"},
                                  headers={"Retry-After": "60"})
        if err_kind == "rate":
            return self.send_json(429, {"error": f"owner {owner or 'anon'} exceeded submit rate limit; limit is {rate}"},
                                  headers={"Retry-After": "60"})
        self.ctx.worker.wake.set()
        return self.send_json(201, {**_redact_job(store.get(job_id)), **extra})

    def read_json(self, limit: int = MAX_BODY) -> dict:
        self._body_read = True
        if (self.headers.get("Transfer-Encoding") or "").strip():
            self.close_connection = True
            raise ValueError("chunked Transfer-Encoding is not supported")
        raw_len = self.headers.get("Content-Length")
        try:
            length = int(raw_len) if raw_len is not None else 0
        except ValueError:
            self.close_connection = True
            raise ValueError("invalid Content-Length") from None
        if length < 0:
            self.close_connection = True
            raise ValueError("invalid Content-Length")
        if length > limit:
            self.close_connection = True
            raise ValueError("request body too large")
        data = json.loads(self.rfile.read(length) or b"{}", parse_constant=_reject_non_finite)
        if not isinstance(data, dict):
            raise ValueError("body must be a JSON object")
        return data

    def do_GET(self) -> None:
        self.route("GET")

    def do_POST(self) -> None:
        self.route("POST")

    def do_DELETE(self) -> None:
        self.route("DELETE")

    def route(self, method: str) -> None:
        self._method = method
        self._who = None
        self._actor = None
        self._body_read = False
        url = urlparse(self.path)
        path = url.path.rstrip("/") or "/"
        query = parse_qs(url.query)
        if method == "GET" and path == "/dashboard":
            if not self._valid_dashboard_host():
                return self.send_json(400, {"error": "invalid Host header"})
            return self.send_text(200, ergonomics.DASHBOARD, "text/html; charset=utf-8", html=True)
        if method == "GET" and path == "/healthz":
            worker = self.ctx.worker
            tick_age = time.monotonic() - worker.last_tick
            alive = worker.is_alive()
            return self.send_json(200 if alive and tick_age < 60 else 503, {
                "ok": alive and tick_age < 60, "version": __version__, "worker_alive": alive,
                "last_tick_age_s": round(tick_age, 1), "control": self.ctx.store.control_state()})
        if not self.authorized():
            address = self.client_address[0] if self.client_address else "?"
            wait = self.ctx.auth_failures.blocked(address)
            if wait:
                return self.send_json(429, {"error": "too many failed authentications from this address; wait and retry"},
                                      headers={"Retry-After": str(int(wait) + 1)})
            self.ctx.auth_failures.record(address)
            return self.send_json(401, {"error": "unauthorized"})
        store = self.ctx.store
        if method == "GET" and path == "/metrics":
            return self.send_text(200, ergonomics.prometheus(store, self.ctx.worker, self.ctx.janitor),
                                  "text/plain; version=0.0.4")
        try:
            if method == "GET" and path == "/v1/whoami":
                who_name, who_admin = self.who()
                return self.send_json(200, {"owner": who_name, "admin": who_admin})
            if method == "GET" and path == "/v1/containers":
                return self.send_containers(query)
            if method == "GET" and path == "/v1/status":
                running = store.running()
                running_redacted = [_redact_job(j) for j in running]
                lanes = {
                    "gpu": next((j for j in running_redacted if j["kind"] == "gpu"), None),
                    "light": [j for j in running_redacted if j["kind"] == "light"],
                    "bench": next((j for j in running_redacted if j["kind"] == "bench"), None),
                }
                from . import breaker as _breaker
                return self.send_json(200, {
                    "running": next(iter(running_redacted), None),
                    "running_all": running_redacted,
                    "lanes": lanes,
                    "control": store.control_state(),
                    "control_meta": store.control_meta(),
                    "stack_broken": _breaker.list_stack_broken(store),
                    "hold": store.hold(),
                    "reservations": reservations.listing(store),
                    "blocks": store.list_blocks(),
                    "queued": [_redact_job(j) for j in self._queued_with_eta(running)],
                    "recent": [_redact_job(j) for j in store.recent(5)],
                    "thermal": self.ctx.worker.thermal.snapshot(),
                    "daemon": {"version": __version__, "sha": build_sha(), "capabilities": list(CAPABILITIES),
                               "host": socket.gethostname(),
                               "bind": self.ctx.bind, "started_at": self.ctx.started_at,
                               "stage_max_mb": staging.limit_bytes() // (1024 * 1024)},
                    "disk": self._disk_summary(store),
                })
            if method == "POST" and path == "/v1/jobs":
                body = self.read_json(limit=staging.body_limit())
                name, admin = self.who()
                if not admin:
                    body["owner"] = name  # an owner token cannot submit as someone else
                req_actor = self.actor(body)
                if req_actor and not body.get("actor"):
                    body["actor"] = req_actor
                clean = validate_submission(body, admin=admin)
                if not body.get("dry_run"):
                    blk = store.matching_block(clean)
                    if blk is not None:
                        store.add_event(
                            "warn", "submit_blocked",
                            f"blocked submit of '{clean.get('label')}' for {clean.get('owner')} "
                            f"(block #{blk['id']}: {blk['reason'][:120]})",
                            {"owner": clean.get("owner"), "actor": clean.get("actor"),
                             "label": clean.get("label"), "project": clean.get("project"), "block_id": blk["id"]})
                        return self.send_json(403, {
                            "error": f"blocked by operator: {blk['reason']} (block #{blk['id']})",
                            "block": blk,
                        })
                refusal = preflight.bench_gate(clean)  # always, not only with --check: a bench must name its code
                if refusal:
                    return self.send_json(422, {"error": "bench refused: " + refusal, "problems": [refusal]})
                notes = preflight.advise(clean, control=store.control_state(), store=store)
                if body.get("check") or body.get("dry_run"):
                    problems = preflight.check(clean, store=store)
                    if body.get("dry_run"):
                        return self.send_json(200, {"dry_run": True, "ok": not problems, "problems": problems,
                                                    "notes": notes})
                    if problems:
                        return self.send_json(422, {"error": "preflight failed: " + "; ".join(problems),
                                                    "problems": problems})
                max_held = None
                if sessions.is_hold(clean):
                    _, max_held = sessions.hold_limits()
                return self.submit_job(clean, notes=notes, max_held_sessions=max_held)
            if path == "/v1/owners":
                _, admin = self.who()
                if not admin:
                    return self.send_json(403, {"error": "owner management needs the admin token"})
                if method == "GET":
                    return self.send_json(200, {"owners": auth.public(self.ctx.home)})
                if method == "POST":
                    body = self.read_json()
                    if body.get("action") == "revoke":
                        revoked = auth.revoke(self.ctx.home, str(body.get("name", "")))
                        return self.send_json(200, {"name": body.get("name"), "revoked": revoked})
                    token = auth.create(self.ctx.home, str(body.get("name", "")))
                    store.add_event("info", "owner_added", f"owner token created for {body.get('name')}")
                    return self.send_json(201, {"name": body.get("name"), "token": token,
                                                "note": "shown once; store it where the owner keeps its secrets"})
            if method == "POST" and path == "/v1/control":
                name, admin = self.who()
                if not admin:
                    return self.send_json(403, {"error": "queue control needs the admin token"})
                body = self.read_json()
                action = body.get("action")
                target = {"pause": "paused", "drain": "draining", "resume": "open"}.get(action)
                if target is None:
                    raise ValueError("action must be pause, drain or resume")
                result = store.set_control(
                    target,
                    actor=name or "admin",
                    source=str(body.get("source") or "api"),
                    reason=(str(body["reason"]) if body.get("reason") else None),
                )
                self.ctx.worker.wake.set()
                return self.send_json(200, {"control": result, "meta": store.control_meta()})
            if method == "GET" and path == "/v1/why-busy":
                from . import whybusy
                return self.send_json(200, whybusy.report(store))
            if method == "GET" and path == "/v1/free":
                from . import freeness
                boot_q = (self.ctx.worker.boot.quarantine() is not None
                          if self.ctx.worker is not None else False)
                return self.send_json(200, self.ctx.probes.get_or_compute(
                    "free", lambda: freeness.report(store, boot_quarantined=boot_q)))
            if method == "POST" and path == "/v1/hold":
                name, admin = self.who()
                if not admin:
                    return self.send_json(403, {"error": "holds need the admin token"})
                body = self.read_json()
                if body.get("action") == "release":
                    released = store.release_hold()
                    self.ctx.worker.wake.set()
                    return self.send_json(200, {"released": released})
                seconds = body.get("seconds") or 0
                if not _is_finite_number(seconds) or not 0 < float(seconds) <= 7 * 86400:
                    raise ValueError("hold seconds must be more than 0 and at most 7 days")
                return self.send_json(200, {"hold": store.set_hold(body.get("reason"), float(seconds), by=name)})
            if method == "POST" and path == "/v1/stop-all":
                _, admin = self.who()
                if not admin:
                    return self.send_json(403, {"error": "stop-all needs the admin token"})
                body = self.read_json()
                raw_timeout = body.get("timeout")
                if raw_timeout is not None and not _is_finite_number(raw_timeout):
                    raise ValueError("timeout must be a finite number")
                timeout = min(300.0, max(0.0, float(raw_timeout if raw_timeout is not None else 45)))
                return self.send_json(200, stop_all(store, self.ctx.janitor, worker=self.ctx.worker,
                                                    cleanup=bool(body.get("cleanup")), timeout=timeout))
            if method == "POST" and path == "/v1/boot/ack":
                _, admin = self.who()
                if not admin:
                    return self.send_json(403, {"error": "boot quarantine ack needs the admin token"})
                cleared = self.ctx.worker.boot.ack()
                self.ctx.worker.wake.set()
                return self.send_json(200, {"cleared": cleared})
            if method == "GET" and path == "/v1/doctor":
                from . import doctor
                who_name, who_admin = self.who()
                req_owner = (query.get("owner", [None])[0] or None) if who_admin else who_name
                cache_key = f"doctor:{req_owner or ''}" if req_owner else "doctor"
                return self.send_json(200, self.ctx.probes.get_or_compute(
                    cache_key,
                    lambda: doctor.report(store, self.ctx.home or home_dir(),
                                          worker=self.ctx.worker, janitor=self.ctx.janitor,
                                          owner=req_owner),
                ))
            if method == "GET" and path == "/v1/events":
                limit = _clamp_limit(query.get("limit", ["50"])[0], 50)
                since = float(query.get("since", ["0"])[0])
                if not math.isfinite(since):
                    raise ValueError("since must be finite")
                if query.get("all", ["0"])[0] in ("1", "true"):
                    return self.send_json(200, {"events": store.events(since=since, limit=limit)})
                # job_finished and queue_empty are routine traffic: one per job would bury the alerts.
                rows = [e for e in store.events(since=since, limit=min(limit * 20 + 200, 10000))
                        if e["kind"] not in notify.ROUTINE_KINDS]
                return self.send_json(200, {"events": rows[:limit]})
            if path == "/v1/blocks":
                name, admin = self.who()
                if method == "GET":
                    inc = query.get("all", ["0"])[0] in ("1", "true")
                    return self.send_json(200, {"blocks": store.list_blocks(include_expired=inc)})
                if method == "POST":
                    if not admin:
                        return self.send_json(403, {"error": "blocklist changes need the admin token"})
                    body = self.read_json() or {}
                    req_actor = self.actor(body)
                    ttl_s = body.get("ttl_s")
                    expires_at = None
                    if ttl_s is not None:
                        if not _is_finite_number(ttl_s) or float(ttl_s) <= 0:
                            raise ValueError("ttl_s must be a positive number of seconds")
                        expires_at = store.clock() + float(ttl_s)
                    blk = store.add_block(
                        body.get("pattern") or "",
                        body.get("reason") or "",
                        field=body.get("field") or "any",
                        created_by=req_actor or name,
                        expires_at=expires_at,
                    )
                    cancelled = []
                    if body.get("cancel"):
                        why = f"blocked by operator: {blk['reason']} (block #{blk['id']})"
                        for j in (*store.queued(), *store.running()):
                            if store._block_matches(blk, j):
                                st = store.request_cancel(
                                    j["id"], force=True, reason=why,
                                    cancelled_by=req_actor or name, operator_cancelled=True)
                                cancelled.append({"id": j["id"], "state": st})
                                self.ctx.worker.wake_session(j["id"])
                        if cancelled:
                            self.ctx.worker.wake.set()
                    store.add_event(
                        "warn", "block_added",
                        f"block #{blk['id']} added by {req_actor or name}: {blk['field']}~{blk['pattern']!r} "
                        f"({blk['reason'][:120]})",
                        {"block_id": blk["id"], "pattern": blk["pattern"], "field": blk["field"],
                         "cancelled_n": len(cancelled), "by": req_actor or name})
                    return self.send_json(201, {"block": blk, "cancelled": cancelled})
            bm = re.fullmatch(r"/v1/blocks/(.+)", path)
            if bm and method == "DELETE":
                name, admin = self.who()
                if not admin:
                    return self.send_json(403, {"error": "blocklist changes need the admin token"})
                ref = unquote(bm.group(1))
                removed = store.remove_block(ref)
                if removed is None:
                    return self.send_json(404, {"error": f"no block matching {ref!r}"})
                req_actor = self.actor()
                store.add_event(
                    "info", "block_removed",
                    f"block #{removed['id']} ({removed['pattern']!r}) removed by {req_actor or name}",
                    {"block_id": removed["id"], "pattern": removed["pattern"], "by": req_actor or name})
                return self.send_json(200, {"removed": removed})
            if method == "GET" and path == "/v1/reservations":
                return self.send_json(200, {"reservations": reservations.listing(store)})
            if method == "POST" and path == "/v1/reserve":
                body = self.read_json()
                name, admin = self.who()
                if body.get("action") == "release":
                    raw_id = body.get("id")
                    if raw_id is None or isinstance(raw_id, bool):
                        raise ValueError("id must be a reservation integer")
                    try:
                        res_id = int(raw_id)
                    except (TypeError, ValueError):
                        raise ValueError("id must be a reservation integer") from None
                    try:
                        released = reservations.release(store, res_id, by=name, admin=admin)
                    except PermissionError as exc:
                        return self.send_json(403, {"error": str(exc)})
                    self.ctx.worker.wake.set()
                    return self.send_json(200, {"id": res_id, "released": released})
                owner = body.get("owner") if admin and body.get("owner") else name
                req_actor = self.actor(body)
                booking = reservations.create(store, owner, body.get("seconds") or 0, body.get("reason"),
                                              start_in=body.get("start_in") or 0, by=name, admin=admin,
                                              actor=req_actor)
                self.ctx.worker.wake.set()
                return self.send_json(201, booking)
            if method == "GET" and path == "/v1/usage":
                now = store.clock()
                since = notify.parse_since(query.get("since", ["7d"])[0], now)
                return self.send_json(200, usage.build(store, since, now, query.get("by", ["project"])[0]))
            if method == "GET" and path == "/v1/models":
                return self.send_json(200, self.ctx.probes.get_or_compute("models", lambda: models.inventory(store)))
            if method == "GET" and path == "/v1/fit":
                model = query.get("model", [""])[0]
                if not MODEL_OK.match(model):
                    raise ValueError("model must be a model name such as qwen3.5:122b")
                url = query.get("url", [None])[0]
                if url and url.rstrip("/") not in ollama.endpoints():
                    raise ValueError("url must be one of the daemon's Ollama endpoints")
                extra = float(query.get("extra_mb", ["0"])[0])
                if not math.isfinite(extra) or not 0 <= extra <= 10_000_000:
                    raise ValueError("extra_mb must be between 0 and 10000000")
                return self.send_json(200, models.fit(model, url.rstrip("/") if url else None, extra))
            if method == "POST" and path == "/v1/pull":
                body = self.read_json()
                name, admin = self.who()
                model = str(body.get("model", ""))
                if not MODEL_OK.match(model):
                    raise ValueError("model must be a model name such as qwen3.5:122b")
                configured = ollama.endpoints()
                url = body.get("url") or (configured[0] if configured else None)
                if not url or url.rstrip("/") not in configured:
                    raise ValueError("url must be one of the daemon's Ollama endpoints, and there must be one")
                keep_model = bool(body.get("keep") or body.get("keep_model"))
                # Pull size admission: refuse if download would breach the free-disk floor.
                from . import hostdisk
                size_b = ollama.model_size(url.rstrip("/"), model)
                # Unknown size: estimate nothing; known remote size from tags only works if already listed.
                # Use optional body.estimated_mb when client knows (HF etc.).
                est_mb = body.get("estimated_mb")
                if est_mb is not None:
                    try:
                        est_mb = float(est_mb)
                    except (TypeError, ValueError):
                        raise ValueError("estimated_mb must be a number") from None
                elif size_b:
                    est_mb = size_b / (1024 * 1024)
                else:
                    est_mb = 0.0
                home = self.ctx.home or home_dir()
                why = hostdisk.pull_size_refusal(home, float(est_mb or 0))
                if why:
                    return self.send_json(409, {"error": why})
                package_dir = str(Path(__file__).resolve().parent.parent)
                # model stays None on the row (historical pull jobs); reclaim reads pull:NAME from label.
                job = {"argv": [sys.executable, "-m", "dgxq.pull", url.rstrip("/"), model], "label": f"pull:{model}",
                       "kind": "light", "model": None, "project": "dgxq", "cwd": None,
                       "env": {"PYTHONPATH": package_dir}, "stall_timeout": 600.0,
                       "owner": body.get("owner") if admin else name, "priority": int(body.get("priority") or 0),
                       "timeout": float(body.get("timeout") or 6 * 3600),
                       "keep_model": keep_model, "bakeoff": not keep_model}
                return self.submit_job(validate_submission(job))
            if method == "GET" and path == "/v1/stacks":
                return self.send_json(200, {"stacks": stacks.listing(self.ctx.home or home_dir(), store)})
            if method == "POST" and path == "/v1/stacks/down":
                _, admin = self.who()
                if not admin:
                    return self.send_json(403, {"error": "stack down needs the admin token"})
                body = self.read_json()
                project = str(body.get("project") or "")
                if not stacks.PROJECT_OK.match(project):
                    raise ValueError("project must be a compose project name")
                try:
                    result = stacks.force_down(
                        self.ctx.home or home_dir(), store, project,
                        force=bool(body.get("force")),
                        compose_file=body.get("file"),
                        env_file=body.get("env_file"),
                    )
                except stacks.StackError as exc:
                    return self.send_json(409, {"error": str(exc)})
                from . import breaker as _breaker
                _breaker.clear_stack_broken(store, project)
                store.add_event("info", "stack_down", f"stack {project}: {result.get('action')}",
                                {"project": project, **{k: result[k] for k in result if k != "project"}})
                return self.send_json(200, result)
            if method == "POST" and path == "/v1/stacks/unblock":
                _, admin = self.who()
                if not admin:
                    return self.send_json(403, {"error": "stack unblock needs the admin token"})
                body = self.read_json()
                project = str(body.get("project") or "")
                if not stacks.PROJECT_OK.match(project):
                    raise ValueError("project must be a compose project name")
                from . import breaker as _breaker
                was = _breaker.stack_broken_by(store, project)
                _breaker.clear_stack_broken(store, project)
                store.add_event("info", "stack_unblock", f"stack {project} cascade cleared",
                                {"project": project, "was_job": was})
                return self.send_json(200, {"project": project, "action": "unblocked", "was_job": was})
            if method == "POST" and path == "/v1/stacks/build":
                # Build/pull images without claiming the GPU lane (callers should use light jobs / operators).
                _, admin = self.who()
                if not admin:
                    return self.send_json(403, {"error": "stack build needs the admin token"})
                body = self.read_json()
                project = str(body.get("project") or "")
                if not stacks.PROJECT_OK.match(project):
                    raise ValueError("project must be a compose project name")
                file = body.get("file")
                if not isinstance(file, str) or not file:
                    raise ValueError("build needs file (compose path on the Spark)")
                timeout = float(body.get("timeout") or 3600.0)
                if timeout < 60 or timeout > 6 * 3600:
                    raise ValueError("timeout must be between 60 and 21600 seconds")
                try:
                    info = stacks.build(project, file, env_file=body.get("env_file"), timeout=timeout)
                except stacks.StackError as exc:
                    return self.send_json(422, {"error": f"stack build failed: {exc}"})
                # Build does not clear sticky broken — images OK does not fix mmproj/mount (#1831).
                # Use unblock/recreate after the host contract is actually fixed.
                store.add_event("info", "stack_build", f"stack {project} built",
                                {"project": project, "build_s": info.get("build_s")})
                return self.send_json(200, info)
            if method == "POST" and path == "/v1/stacks/check":
                body = self.read_json() or {}
                project = str(body.get("project") or "")
                if not stacks.PROJECT_OK.match(project):
                    raise ValueError("project must be a compose project name")
                file = body.get("file")
                if not isinstance(file, str) or not file:
                    raise ValueError("check needs file (compose path on the Spark)")
                env_file = body.get("env_file")
                problems = []
                try:
                    problems.extend(stacks.host_contract_problems(
                        project, file, env_file, require_config=True))
                    missing = stacks.missing_images(project, file, env_file)
                    if missing:
                        problems.append(
                            f"images missing: {', '.join(missing[:6])}"
                            + ("…" if len(missing) > 6 else ""))
                except stacks.StackError as exc:
                    return self.send_json(422, {"error": str(exc), "ok": False, "problems": [str(exc)]})
                mem = stacks.cold_start_mem_refusal(project, recreate=True, already_up=False)
                if mem:
                    problems.append(mem)
                return self.send_json(200, {
                    "project": project, "file": file, "ok": not problems, "problems": problems,
                })
            if method == "POST" and path == "/v1/stacks/recreate":
                _, admin = self.who()
                if not admin:
                    return self.send_json(403, {"error": "stack recreate needs the admin token"})
                body = self.read_json()
                project = str(body.get("project") or "")
                if not stacks.PROJECT_OK.match(project):
                    raise ValueError("project must be a compose project name")
                file = body.get("file")
                if not isinstance(file, str) or not file:
                    raise ValueError("recreate needs file (compose path on the Spark)")
                mem = stacks.cold_start_mem_refusal(project, recreate=True, already_up=False)
                if mem:
                    return self.send_json(422, {"error": mem})
                try:
                    stacks.force_down(
                        self.ctx.home or home_dir(), store, project,
                        force=bool(body.get("force")),
                        compose_file=file,
                        env_file=body.get("env_file"),
                    )
                except stacks.StackError as exc:
                    return self.send_json(409, {"error": str(exc)})
                # Bring it back up as a managed stack (no job holder yet). Default --no-build.
                wait = float(body.get("wait") or stacks.WAIT_DEFAULT_S)
                stack_spec = {"file": file, "project": project, "wait": wait,
                              "recreate": False, "allow_partial": False,
                              "build": bool(body.get("build"))}
                if body.get("env_file"):
                    stack_spec["env_file"] = body["env_file"]
                # Use a synthetic job id of 0 so holders exclude nothing meaningful; acquire needs an id.
                try:
                    info = stacks.acquire(self.ctx.home or home_dir(), store, 0, stack_spec, None)
                except stacks.StackError as exc:
                    return self.send_json(422, {"error": f"stack recreate failed: {exc}"})
                from . import breaker as _breaker
                _breaker.clear_stack_broken(store, project)
                store.add_event("info", "stack_recreate", f"stack {project} recreated",
                                {"project": project, "up_s": info.get("up_s")})
                return self.send_json(200, {"project": project, "action": "recreated", **info})
            if method == "POST" and path == "/v1/jobs/cancel":
                # Bulk cancel: {ids: [...]} or {mine_queued: true, match: "label", owner, actor, all}
                name, admin = self.who()
                body = self.read_json() or {}
                req_actor = self.actor(body)
                reason_raw = body.get("reason")
                if reason_raw is not None and not isinstance(reason_raw, str):
                    raise ValueError("reason must be a string")
                reason_txt = (reason_raw or "").strip()[:300] or None
                full_reason = (
                    f"cancelled by {req_actor}: {reason_txt}" if req_actor and reason_txt
                    else reason_txt or (f"cancelled by {req_actor}" if req_actor else None)
                )
                cancelled_by = req_actor or name
                force_cancel = bool(body.get("force"))
                ids = body.get("ids")
                results = []
                if body.get("mine_queued"):
                    match = (body.get("match") or "").lower()
                    cancel_all = bool(body.get("all"))
                    if cancel_all and not admin:
                        return self.send_json(403, {"error": "cancelling all owners' queued jobs needs the admin token"})
                    filter_owner = None
                    if not admin:
                        filter_owner = name
                    elif not cancel_all and body.get("owner"):
                        filter_owner = str(body.get("owner"))
                    filter_actor = None if (admin and cancel_all) else req_actor
                    for job in store.queued():
                        if filter_owner is not None and job.get("owner") != filter_owner:
                            continue
                        if filter_actor is not None and job.get("actor") != filter_actor:
                            continue
                        if match and match not in (job.get("label") or "").lower() \
                                and match not in " ".join(job.get("argv") or []).lower():
                            continue
                        try:
                            state = store.request_cancel(
                                job["id"], owner=None if admin else name, force=force_cancel,
                                reason=full_reason, cancelled_by=cancelled_by, actor=req_actor)
                        except PermissionError as exc:
                            results.append({"id": job["id"], "error": str(exc)})
                            continue
                        results.append({"id": job["id"], "state": state})
                    self.ctx.worker.wake.set()
                    return self.send_json(200, {"cancelled": results})
                if not isinstance(ids, list) or not ids or not all(
                        isinstance(i, int) and not isinstance(i, bool) and i > 0 for i in ids):
                    raise ValueError("ids must be a non-empty list of job ids (or set mine_queued)")
                for job_id in ids:
                    job = store.get(job_id)
                    if job is None:
                        results.append({"id": job_id, "error": f"no job {job_id}"})
                        continue
                    cross_actor = (job.get("state") == "running" and req_actor and job.get("actor")
                                   and job.get("actor") != req_actor)
                    try:
                        state = store.request_cancel(
                            job_id, owner=None if admin else name, force=force_cancel,
                            reason=full_reason, cancelled_by=cancelled_by, actor=req_actor)
                    except PermissionError as exc:
                        results.append({"id": job_id, "error": str(exc)})
                        continue
                    if cross_actor and force_cancel:
                        store.add_event(
                            "warn", "cancel_override",
                            f"{cancelled_by} force-cancelled running job #{job_id} (actor {job.get('actor')!r})"
                            + (f": {reason_txt[:120]}" if reason_txt else ""),
                            {"job": job_id, "by": cancelled_by, "job_actor": job.get("actor")})
                    results.append({"id": job_id, "state": state})
                    self.ctx.worker.wake_session(job_id)
                self.ctx.worker.wake.set()
                return self.send_json(200, {"cancelled": results})
            if method == "GET" and path == "/v1/disk":
                name, admin = self.who()
                host = query.get("host", ["0"])[0] in ("1", "true", "yes")
                req_owner = (query.get("owner", [None])[0] or None) if admin else name
                return self.send_json(200, disk.usage_report(
                    self.ctx.home or home_dir(), store, owner=req_owner, admin=admin,
                    host=host))
            if method == "POST" and path == "/v1/reclaim":
                name, admin = self.who()
                body = self.read_json() or {}
                dry_run = bool(body.get("dry_run", True))
                apply = bool(body.get("apply"))
                if apply:
                    dry_run = False
                if not dry_run and not admin and not body.get("yes"):
                    # Non-admin may dry-run; apply needs yes=true (agents pass --yes).
                    if not body.get("yes"):
                        return self.send_json(400, {"error": "reclaim apply needs yes=true (or dry_run)"})
                from . import reclaim
                home = self.ctx.home or home_dir()
                include_orphans = bool(body.get("orphans", True))
                plan = reclaim.build_plan(
                    store, home=home, include_safe=True, include_stage=True,
                    include_orphans=include_orphans)
                if dry_run:
                    return self.send_json(200, plan)
                report = reclaim.apply_plan(store, plan, dry_run=False)
                store.add_event(
                    "info", "reclaim",
                    f"manual reclaim by {name}: deleted={len(report.get('deleted') or [])} "
                    f"~{report.get('reclaimed_mb', 0):.0f} MB",
                    {"owner": name, "deleted_n": len(report.get("deleted") or []),
                     "reclaimed_mb": report.get("reclaimed_mb")})
                return self.send_json(200, report)
            if method == "POST" and path == "/v1/jobs/forget":
                name, admin = self.who()
                body = self.read_json() or {}
                ids = body.get("ids")
                mine = bool(body.get("mine"))
                older_than_s = body.get("older_than_s")
                if older_than_s is not None:
                    if not _is_finite_number(older_than_s) or float(older_than_s) < 0:
                        raise ValueError("older_than_s must be a non-negative number")
                    older_than_s = float(older_than_s)
                match_label = body.get("match")
                if match_label is not None and not isinstance(match_label, str):
                    raise ValueError("match must be a string")
                if ids is not None:
                    if not isinstance(ids, list) or not all(
                            isinstance(i, int) and not isinstance(i, bool) and i > 0 for i in ids):
                        raise ValueError("ids must be a list of positive job ids")
                if not mine and not ids:
                    raise ValueError("give ids, or set mine with optional older_than_s / match")
                try:
                    result = disk.forget_many(
                        self.ctx.home or home_dir(), store,
                        ids=ids, mine=mine, owner=name, admin=admin,
                        older_than_s=older_than_s, match=match_label,
                        purge_row=bool(body.get("purge_row")),
                        force=bool(body.get("force")),
                        dry_run=bool(body.get("dry_run")),
                        i_pulled=bool(body.get("i_pulled")),
                    )
                except ValueError as exc:
                    return self.send_json(400, {"error": str(exc)})
                return self.send_json(200, result)
            if method == "POST" and path == "/v1/jobs/retry":
                # Bulk retry: {mine: true, failed: true, match, since_s, dry_run, override_breaker}
                # Retries the latest failed job per label (avoids re-queueing every overnight attempt).
                from . import breaker as _breaker
                name, admin = self.who()
                body = self.read_json() or {}
                if not body.get("mine") or not body.get("failed"):
                    raise ValueError("bulk retry needs mine=true and failed=true "
                                     "(use POST /v1/jobs/{id}/retry for one id)")
                since_s = body.get("since_s", 12 * 3600.0)
                if not _is_finite_number(since_s) or float(since_s) <= 0:
                    raise ValueError("since_s must be a positive number of seconds")
                since_s = float(since_s)
                match = (body.get("match") or "").lower()
                dry_run = bool(body.get("dry_run"))
                override_breaker = bool(body.get("override_breaker"))
                now = store.clock()
                latest_by_label: dict[str, dict] = {}
                for job in store.ended_since(now - since_s):
                    if job.get("state") != "failed" or job.get("session"):
                        continue
                    if job.get("owner") != name:
                        continue
                    if match and match not in (job.get("label") or "").lower() \
                            and match not in " ".join(job.get("argv") or []).lower():
                        continue
                    key = job.get("label") or f"__id_{job['id']}"
                    prev = latest_by_label.get(key)
                    if prev is None or job["id"] > prev["id"]:
                        latest_by_label[key] = job
                candidates = sorted(latest_by_label.values(), key=lambda j: j["id"])
                results = []
                if dry_run:
                    for job in candidates:
                        results.append({"id": job["id"], "label": job.get("label"), "action": "would_retry"})
                    return self.send_json(200, {"retried": results, "count": len(results), "dry_run": True})
                for old in candidates:
                    try:
                        raw: dict = {}
                        spec = old.get("submit_spec") if isinstance(old.get("submit_spec"), dict) else {}
                        positive_optional = {"lease_s", "max_wait", "stall_timeout", "timeout"}
                        empty_as_none = {"checkout", "stack", "collect", "require_manifest", "keep_warm",
                                         "allow_noisy", "bench_fail_fast"}
                        for field in RETRYABLE_FIELDS:
                            val = old.get(field)
                            if val is None and field in spec:
                                val = spec[field]
                            if field == "max_attempts" and not old.get("resumable"):
                                continue
                            if field == "crash_loop_guard":
                                raw[field] = True if val is None else bool(val)
                            elif field in positive_optional:
                                if val is not None and float(val) > 0:
                                    raw[field] = val
                            elif field in empty_as_none:
                                if val:
                                    raw[field] = val
                            elif val is not None:
                                raw[field] = val
                        old_env = old.get("env") if isinstance(old.get("env"), dict) else {}
                        missing = sorted(k for k, v in old_env.items() if _is_secret_env(k, str(v)))
                        if missing:
                            results.append({"id": old["id"], "label": old.get("label"),
                                            "error": f"needs secret env re-supply: {', '.join(missing)}"})
                            continue
                        raw["env"] = {k: v for k, v in old_env.items() if not _is_secret_env(k, str(v))}
                        raw["retry_of"] = old["id"]
                        raw["owner"] = name
                        # Drop after chains so bulk retry does not rebuild cascade cancels.
                        raw.pop("after_ids", None)
                        raw.pop("after_any_ids", None)
                        clean = validate_submission(raw, admin=admin)
                        clean.pop("_files", None)
                        clean["submit_spec"] = _build_submit_spec(clean)
                        blk = store.matching_block(clean)
                        if blk is not None:
                            results.append({"id": old["id"], "label": old.get("label"),
                                            "error": f"blocked by operator: {blk['reason']} (block #{blk['id']})",
                                            "block": blk})
                            continue
                        # Same refuse path as submit_job; enforce inflight even for retry_of.
                        refusal, _status = _breaker.refuse_submit(
                            store, clean, override=override_breaker, enforce_inflight=True)
                        if refusal:
                            entry = {"id": old["id"], "label": old.get("label"), "error": refusal["error"]}
                            for key in ("breaker", "inflight", "stack_broken"):
                                if key in refusal:
                                    entry[key] = refusal[key]
                            results.append(entry)
                            continue
                        job_id, prior, err_kind = store.submit_checked(
                            idem_window_s=IDEM_WINDOW_S,
                            max_queued=int(_env("DGXQ_MAX_QUEUED_PER_OWNER", 50)),
                            rate_limit=int(_env("DGXQ_MAX_SUBMITS_PER_MIN", 60)),
                            rate_window_s=60.0, **clean)
                        if err_kind:
                            results.append({"id": old["id"], "error": err_kind})
                            continue
                        new_id = prior["id"] if prior else job_id
                        results.append({"id": old["id"], "label": old.get("label"), "new_id": new_id,
                                        "action": "retried", "replayed": prior is not None})
                    except Exception as exc:
                        results.append({"id": old["id"], "error": str(exc)})
                self.ctx.worker.wake.set()
                return self.send_json(200, {"retried": results, "count": len(results), "dry_run": False})
            if method == "GET" and path == "/v1/digest":
                who_name, who_admin = self.who()
                text = query.get("since", [""])[0]
                if text == "last":
                    seen = store.kv_get(notify.seen_key(who_name))
                    since_ts = float(seen) if seen else notify.parse_since("12h", store.clock())
                else:
                    since_ts = notify.parse_since(text or "12h", store.clock())
                owner = query.get("owner", [None])[0]
                # Non-admin defaults to mine (fleet-wide digest needs the admin token).
                if not who_admin:
                    if query.get("all", ["0"])[0] in ("1", "true"):
                        return self.send_json(403, {"error": "fleet-wide digest needs the admin token"})
                    owner = who_name
                elif query.get("mine", ["0"])[0] in ("1", "true") and not owner:
                    owner = who_name
                report = notify.digest(store, since_ts, owner=owner)
                if query.get("mark", ["0"])[0] in ("1", "true"):
                    store.kv_set(notify.seen_key(who_name), report["until"])
                return self.send_json(200, report)
            if method == "GET" and path == "/v1/pins":
                return self.send_json(200, {"pins": [{"url": u, "model": m} for u, m in reaper.pins(store)]})
            if method == "POST" and path == "/v1/pins":
                _, admin = self.who()
                if not admin:
                    return self.send_json(403, {"error": "model pinning needs the admin token"})
                body = self.read_json()
                model = body.get("model")
                if not isinstance(model, str) or not model:
                    raise ValueError("model must be a non-empty string")
                configured = ollama.endpoints()
                url = body.get("url") or (configured[0] if configured else None)
                if not url or not isinstance(url, str):
                    raise ValueError("no Ollama endpoint configured (set DGXQ_OLLAMA_URLS or pass url)")
                url = url.rstrip("/")
                if url not in configured:
                    raise ValueError("url must be one of the daemon's configured Ollama endpoints")
                if body.get("action") == "unpin":
                    reaper.unpin(store, url, model)
                elif body.get("action") in (None, "pin"):
                    reaper.pin(store, url, model)
                else:
                    raise ValueError("action must be pin or unpin")
                return self.send_json(200, {"url": url, "model": model, "pinned": body.get("action") != "unpin"})
            if method == "GET" and path == "/v1/jobs":
                who_name, who_admin = self.who()
                limit = _clamp_limit(query.get("limit", ["20"])[0], 20)
                project = query.get("project", [None])[0]
                state = query.get("state", [None])[0]
                text = (query.get("q", [None])[0] or "").lower()
                owner = query.get("owner", [None])[0]
                if query.get("mine", ["0"])[0] in ("1", "true") and not who_admin:
                    owner = who_name
                label = query.get("label", [None])[0]
                if query.get("finished", ["0"])[0] in ("1", "true"):
                    states = TERMINAL
                else:
                    states = (state,) if state else (*TERMINAL, "queued", "running")
                fetch_n = min(limit * 20, 5000) if text else limit
                rows = store.recent(fetch_n, project, owner=owner, states=states, label=label)
                if text:
                    rows = [j for j in rows if text in (j["label"] or "").lower()
                            or text in " ".join(j["argv"]).lower() or text in (j["project"] or "").lower()]
                return self.send_json(200, {"jobs": [_redact_job(j) for j in rows[:limit]]})
            match = re.fullmatch(r"/v1/jobs/(\d+)(/logs|/cancel|/heartbeat|/artifacts|/amend|/retry)?", path)
            if match:
                job_id = int(match.group(1))
                job = store.get(job_id)
                if job is None:
                    return self.send_json(404, {"error": f"no job {job_id}"})
                if match.group(2) == "/retry" and method == "POST":
                    return self._handle_retry(store, job)
                if match.group(2) is None and method == "GET":
                    return self.send_json(200, _redact_job(
                        disk.attach_disk_fields(job, self.ctx.home or home_dir())))
                if match.group(2) == "/artifacts" and method == "GET":
                    name, admin = self.who()
                    if not admin and job.get("owner") != name:
                        return self.send_json(403, {"error": f"artifacts of job {job_id} belong to {job.get('owner') or 'admin'}"})
                    rel = query.get("path", [None])[0]
                    if rel is not None and query.get("raw", ["0"])[0] == "1":
                        try:
                            target = capture.resolve_artifact(job.get("job_dir"), rel)
                            size = target.stat().st_size
                        except FileNotFoundError as exc:
                            return self.send_json(404, {"error": str(exc)})
                        if size > ARTIFACT_RAW_MAX:
                            return self.send_json(413, {"error": "artifact is larger than 64 MB: copy it another way"})
                        try:
                            disk.mark_pulled(store, job_id)
                        except Exception:
                            pass
                        return self.send_file(200, target, size, "application/octet-stream")
                    if rel is not None:
                        try:
                            data, truncated = capture.read_artifact(job.get("job_dir"), rel)
                        except FileNotFoundError as exc:
                            return self.send_json(404, {"error": str(exc)})
                        return self.send_json(200, {
                            "path": rel,
                            "text": data.decode("utf-8", errors="replace"),
                            "bytes": len(data),
                            "truncated": truncated,
                        })
                    return self.send_json(200, {"artifacts": ergonomics.artifacts(job.get("job_dir"))})
                if match.group(2) == "/logs" and method == "GET":
                    name, admin = self.who()
                    if not admin and job.get("owner") != name:
                        return self.send_json(403, {
                            "error": f"logs of job {job_id} belong to {job.get('owner') or 'admin'}"})
                    raw_tail = query.get("tail", [None])[0]
                    tail = int(raw_tail) if raw_tail is not None else None
                    if tail is not None and tail < 0:
                        raise ValueError("tail must be a non-negative integer")
                    return self.send_logs(job, int(query.get("offset", ["0"])[0]), tail=tail)
                name, admin = self.who()
                if match.group(2) == "/cancel" and method == "POST":
                    cbody = self.read_json() or {}
                    req_actor = self.actor(cbody)
                    reason_raw = cbody.get("reason")
                    if reason_raw is not None and not isinstance(reason_raw, str):
                        raise ValueError("reason must be a string")
                    reason_txt = (reason_raw or "").strip()[:300] or None
                    full_reason = (
                        f"cancelled by {req_actor}: {reason_txt}" if req_actor and reason_txt
                        else reason_txt or (f"cancelled by {req_actor}" if req_actor else None)
                    )
                    cancelled_by = req_actor or name
                    force_cancel = bool(cbody.get("force"))
                    cross_actor = (job.get("state") == "running" and req_actor and job.get("actor")
                                   and job.get("actor") != req_actor)
                    try:
                        state = store.request_cancel(
                            job_id, owner=None if admin else name, force=force_cancel,
                            reason=full_reason, cancelled_by=cancelled_by, actor=req_actor)
                    except PermissionError as exc:
                        return self.send_json(403, {"error": str(exc)})
                    if cross_actor and force_cancel:
                        store.add_event(
                            "warn", "cancel_override",
                            f"{cancelled_by} force-cancelled running job #{job_id} (actor {job.get('actor')!r})"
                            + (f": {reason_txt[:120]}" if reason_txt else ""),
                            {"job": job_id, "by": cancelled_by, "job_actor": job.get("actor")})
                    self.ctx.worker.wake.set()
                    self.ctx.worker.wake_session(job_id)
                    return self.send_json(200, {"id": job_id, "state": state})
                if match.group(2) == "/amend" and method == "POST":
                    try:
                        result = amend.apply(store, job_id, self.read_json(), who=name, admin=admin)
                    except amend.AmendError as exc:
                        return self.send_json(exc.status, {"error": str(exc)})
                    if result["changed"]:
                        self.ctx.worker.wake.set()  # a new priority can change which queued job starts next
                    return self.send_json(200, {"id": job_id, "changed": result["changed"],
                                                "changes": result["changes"], "job": _redact_job(result["job"])})
                if match.group(2) == "/heartbeat" and method == "POST":
                    if not admin and job.get("owner") != name:
                        return self.send_json(403, {"error": f"job {job_id} belongs to {job.get('owner') or 'admin'}"})
                    store.heartbeat(job_id)
                    updated = store.get(job_id)
                    return self.send_json(200, {"id": job_id, "heartbeat_at": updated["heartbeat_at"] if updated else None})
            if path == "/v1/sessions" and method == "GET":
                who_name, who_admin = self.who()
                limit = _clamp_limit(query.get("limit", ["20"])[0], 20)
                rows = [_redact_job(j) for j in store.recent(min(limit * 10, 2000), states=(*TERMINAL, "queued", "running"))
                        if j.get("session") and (who_admin or j.get("owner") == who_name)][:limit]
                ids = [r["id"] for r in rows]
                counts = store.session_step_counts(ids)
                steps_by_job = store.session_steps_batch(ids)
                for row in rows:
                    row["step_count"] = counts.get(row["id"], 0)
                    row["steps"] = [_redact_step(s) for s in steps_by_job.get(row["id"], [])]
                return self.send_json(200, {"sessions": rows})
            sm = re.fullmatch(r"/v1/sessions/(\d+)(/exec|/end|/steps/(\d+)(/logs)?)?", path)
            if sm:
                return self._handle_session(method, sm, query)
            return self.send_json(404, {"error": "not found"})
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True
            return
        except (ValueError, json.JSONDecodeError) as exc:
            return self.send_json(400, {"error": str(exc)})
        except Exception as exc:
            log(f"{method} {self.path}: {exc!r}")
            try:
                return self.send_json(500, {"error": "internal error"})
            except (BrokenPipeError, ConnectionResetError):
                self.close_connection = True
                return

    def _queued_with_eta(self, running=None) -> list[dict]:
        store = self.ctx.store
        queued = store.queued()
        eta = ergonomics.queued_eta(store, store.running() if running is None else running, queued)
        for job in queued:
            job["eta_s"] = eta.get(job["id"])
        return queued

    def send_bytes(self, code: int, data: bytes, content_type: str) -> None:
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def send_file(self, code: int, path: Path, size: int, content_type: str) -> None:
        """Stream an artifact file in bounded chunks so large downloads never spike daemon RAM."""
        with open(path, "rb") as handle:
            self.send_response(code)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(size))
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            remaining = size
            while remaining > 0:
                chunk = handle.read(min(ARTIFACT_STREAM_CHUNK, remaining))
                if not chunk:
                    self.close_connection = True
                    break
                self.wfile.write(chunk)
                remaining -= len(chunk)

    def send_containers(self, query: dict) -> None:
        """Read-only view of the Spark's containers: the list, or one service's recent logs. Replaces ssh + docker ps."""
        project = (query.get("project") or [None])[0]
        service = (query.get("logs") or [None])[0]
        if project is not None and not stacks.PROJECT_OK.match(project):
            raise ValueError("project must be a compose project name")
        if service is not None and not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", service):
            raise ValueError("logs must name a compose service")
        tail = _clamp_limit((query.get("tail") or [None])[0], 200, 2000)
        if project is not None:
            rows = docker.project_containers(project)
        else:
            rows = docker.inspect((docker.all_ids() or [])[:200])
        if service is not None:
            found = [r for r in rows if r.get("service") == service]
            if not found:
                return self.send_json(404, {"error": f"no container of service {service!r} in project {project!r}"})
            return self.send_json(200, {"service": service, "containers": [
                {"name": r["name"], "running": r["running"], "logs": docker.logs(r["id"], tail=tail)} for r in found]})
        return self.send_json(200, {"containers": [
            {"name": r["name"], "project": r["project"], "service": r["service"], "running": r["running"],
             "health": r["health"], "image": r["image"], "started": r["started"], "exit_code": r["exit_code"]}
            for r in rows]})

    def send_text(self, code: int, text: str, content_type: str, html: bool = False) -> None:
        body = text.encode()
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Cache-Control", "no-store")
        if html:
            self.send_header("X-Frame-Options", "DENY")
            self.send_header(
                "Content-Security-Policy",
                "default-src 'self'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; frame-ancestors 'none'",
            )
        self.end_headers()
        self.wfile.write(body)

    def _handle_retry(self, store, old: dict) -> None:
        """Clone a prior job server-side without losing flags or non-secret environment variables."""
        name, admin = self.who()
        job_id = old["id"]
        if not admin and old.get("owner") != name:
            return self.send_json(403, {"error": f"job {job_id} belongs to {old.get('owner') or 'admin'}"})
        if old.get("session"):
            return self.send_json(422, {"error": f"#{job_id} was a workflow session; start a new one with `dgxq session start`"})
        ov = self.read_json() or {}
        if not isinstance(ov, dict):
            raise ValueError("retry overrides must be a JSON object")

        # Start from the stored submit_spec (if present) layered with live job columns so `dgxq amend` changes
        # (e.g. extended timeout) are preserved alongside every submitted flag.
        raw: dict = {}
        spec = old.get("submit_spec") if isinstance(old.get("submit_spec"), dict) else {}
        positive_optional = {"lease_s", "max_wait", "stall_timeout", "timeout"}
        empty_as_none = {"checkout", "stack", "collect", "require_manifest", "keep_warm",
                         "allow_noisy", "bench_fail_fast"}
        for field in RETRYABLE_FIELDS:
            val = old.get(field)
            if val is None and field in spec:
                val = spec[field]
            if field == "max_attempts" and not old.get("resumable"):
                continue
            if field == "crash_loop_guard":
                raw[field] = True if val is None else bool(val)
            elif field in positive_optional:
                if val is not None and float(val) > 0:
                    raw[field] = val
            elif field in empty_as_none:
                if val:
                    raw[field] = val
            elif val is not None:
                raw[field] = val

        # Smart env reuse: carry non-secret env vars automatically, require explicit re-supply or --unset-env for secrets.
        old_env = old.get("env") if isinstance(old.get("env"), dict) else {}
        unset_raw = ov.get("unset_env") or []
        if not isinstance(unset_raw, list) or not all(isinstance(k, str) and k for k in unset_raw):
            raise ValueError("unset_env must be a list of environment variable names")
        unset_env = set(unset_raw)
        ov_env = ov.get("env") or {}
        if not isinstance(ov_env, dict):
            raise ValueError("env must be an object of string key/value pairs")

        missing_secrets = sorted(
            k for k, v in old_env.items()
            if _is_secret_env(k, str(v)) and k not in ov_env and k not in unset_env
        )
        if missing_secrets:
            return self.send_json(422, {
                "error": (f"#{job_id} had secret environment variables {', '.join(missing_secrets)}. "
                          "Pass each one again with -e NAME=VALUE (or --unset-env NAME to drop it)"),
                "missing_env": missing_secrets,
            })

        merged_env = {
            k: v for k, v in old_env.items()
            if not _is_secret_env(k, str(v)) and k not in unset_env
        }
        for k, v in ov_env.items():
            merged_env[k] = v
        raw["env"] = merged_env

        # Apply explicit caller overrides.
        override_keys = (
            "label", "timeout", "stall_timeout", "priority", "allow_noisy", "bench_wait",
            "bench_cool_below_c", "bench_fail_fast", "crash_loop_guard", "after_ids",
            "after_any_ids", "stack", "notify", "max_wait", "lease_s", "cwd", "argv",
            "project", "model", "ollama_url", "keep_warm", "resumable", "max_attempts",
            "override_breaker",
        )
        for key in override_keys:
            if key in ov and ov[key] is not None:
                raw[key] = ov[key]
        if ov.get("unset_stack"):
            raw.pop("stack", None)
        if ov.get("override_breaker"):
            raw["override_breaker"] = True

        raw["retry_of"] = job_id
        raw["owner"] = (ov.get("owner") or old.get("owner") or name) if admin else name
        if raw.get("after_ids") and raw.get("kind", "gpu") in ("gpu", "bench"):
            raw["strict_after"] = True if ov.get("strict_after") is None else bool(ov.get("strict_after"))
        elif ov.get("strict_after"):
            raw["strict_after"] = True
        clean = validate_submission(raw, admin=admin)
        refusal = preflight.bench_gate(clean)
        if refusal:
            return self.send_json(422, {"error": "bench refused: " + refusal, "problems": [refusal]})
        notes = preflight.advise(clean, control=store.control_state(), store=store)
        do_check = True if "check" not in ov else bool(ov.get("check"))
        dry_run = bool(ov.get("dry_run"))
        if do_check or dry_run:
            problems = preflight.check(clean, store=store)
            if dry_run:
                return self.send_json(200, {
                    "dry_run": True,
                    "ok": not problems,
                    "problems": problems,
                    "notes": notes,
                    "retry_of": job_id,
                    "spec": _build_submit_spec(clean),
                })
            if problems:
                return self.send_json(422, {"error": "preflight failed: " + "; ".join(problems),
                                            "problems": problems})
        return self.submit_job(clean, notes=notes)

    def _handle_session(self, method: str, match, query: dict) -> None:
        store = self.ctx.store
        job_id = int(match.group(1))
        sub = match.group(2)
        name, admin = self.who()
        if sub == "/exec" and method == "POST":
            body = self.read_json()
            clean = sessions.validate_step(body)
            step, err, status = store.add_session_step_if_open(
                job_id, clean["argv"], cwd=clean["cwd"], env=clean["env"], timeout=clean["timeout"],
                owner=None if admin else name, admin=admin,
            )
            if err is not None:
                return self.send_json(status, {"error": err})
            self.ctx.worker.wake_session(job_id)
            return self.send_json(201, _redact_step(step))
        job = store.get(job_id)
        if job is None or not job.get("session"):
            return self.send_json(404, {"error": f"no session {job_id}"})
        if sub is None and method == "GET":
            return self.send_json(200, {**_redact_job(job),
                                        "steps": [_redact_step(s) for s in store.session_steps(job_id)]})
        if sub == "/end" and method == "POST":
            try:
                state = store.request_session_end(job_id, owner=None if admin else name, force=admin)
            except PermissionError as exc:
                return self.send_json(403, {"error": str(exc)})
            self.ctx.worker.wake.set()
            self.ctx.worker.wake_session(job_id)
            return self.send_json(200, {"id": job_id, "state": state})
        if match.group(3) is not None and method == "GET":
            step_id = int(match.group(3))
            step = store.get_session_step(step_id)
            if step is None or step["job_id"] != job_id:
                return self.send_json(404, {"error": f"no step {step_id} in session {job_id}"})
            if match.group(4) == "/logs":
                if not admin and job.get("owner") != name:
                    return self.send_json(403, {
                        "error": f"logs of session {job_id} belong to {job.get('owner') or 'admin'}"})
                return self._send_step_logs(step, int(query.get("offset", ["0"])[0]))
            return self.send_json(200, _redact_step(step))
        return self.send_json(404, {"error": "not found"})

    def _send_step_logs(self, step: dict, offset: int) -> None:
        path = Path(step["log_path"]) if step.get("log_path") else None
        data = b""
        if path is not None:
            try:
                with open(path, "rb") as handle:
                    handle.seek(max(offset, 0))
                    data = handle.read(MAX_LOG_CHUNK)
            except OSError:
                data = b""
        self.send_json(200, {
            "data": data.decode("utf-8", errors="replace"),
            "next": max(offset, 0) + len(data),
            "state": step["state"],
            "terminal": step["state"] in TERMINAL,
        })

    def send_logs(self, job: dict, offset: int, tail: int | None = None) -> None:
        path = self.ctx.worker.log_path(job["id"])
        data = b""
        size = 0
        next_off = max(offset, 0)
        try:
            with open(path, "rb") as handle:
                size = os.fstat(handle.fileno()).st_size
                if tail is not None:
                    # Read from the end of the file in growing windows until we have `tail` lines or reach BOF.
                    if tail == 0:
                        data = b""
                    else:
                        window = min(size, max(65536, min(MAX_LOG_CHUNK * 4, tail * 512)))
                        start = max(0, size - window)
                        handle.seek(start)
                        buf = handle.read(size - start)
                        while start > 0 and buf.count(b"\n") <= tail and len(buf) < MAX_LOG_CHUNK * 4:
                            step = min(start, MAX_LOG_CHUNK)
                            start -= step
                            handle.seek(start)
                            buf = handle.read(step) + buf
                        lines = buf.splitlines(keepends=True)
                        data = b"".join(lines[-tail:])
                    next_off = size
                else:
                    handle.seek(max(offset, 0))
                    data = handle.read(MAX_LOG_CHUNK)
                    next_off = max(offset, 0) + len(data)
        except OSError:
            data = b""
        self.send_json(200, {
            "data": data.decode("utf-8", errors="replace"),
            "next": next_off,
            "size": size,
            "tail_applied": tail is not None,
            "state": job["state"],
            "terminal": job["state"] in TERMINAL,
        })


def stop_all(store, janitor=None, cleanup: bool = False, timeout: float = 45.0, worker=None) -> dict:
    """Cancel every queued job and every running job. With cleanup, wait up to timeout for running jobs to
    finish stopping, then run one janitor sweep (unload models, stop stray containers) if the box is empty."""
    cancelled = [j["id"] for j in store.queued() if store.request_cancel(j["id"], force=True) == "cancelled"]
    cancelling = [j["id"] for j in store.running() if store.request_cancel(j["id"], force=True) == "cancelling"]
    if worker is not None:
        worker.wake.set()
        worker.session_wake.set()
    report = {"cancelled": cancelled, "cancelling": cancelling, "running_left": [], "cleanup": None}
    store.add_event("warn", "stop_all", f"stop-all: {len(cancelled)} queued and {len(cancelling)} running cancelled")
    if cleanup:
        end = time.monotonic() + timeout
        while store.running() and time.monotonic() < end:
            time.sleep(0.2)
        report["running_left"] = [j["id"] for j in store.running()]
        if janitor is not None and not report["running_left"]:
            report["cleanup"] = janitor.sweep(force=True)
    return report


def _restart_ready(ctx: Context, key: str) -> bool:
    """Exponential backoff (0s first, then 5s..60s) if a thread crashes repeatedly within 60s."""
    state = getattr(ctx, "_restart_state", None)
    if state is None:
        return True
    now = time.monotonic()
    info = state.get(key)
    if info is None or now - info["last_at"] > 60.0:
        state[key] = {"last_at": now, "delay": 5.0}
        return True
    if now - info["last_at"] < info["delay"]:
        return False
    state[key] = {"last_at": now, "delay": min(60.0, info["delay"] * 2.0)}
    return True


def supervise_once(ctx: Context, janitor=None) -> bool:
    """If a started worker or janitor thread has died, replace it while keeping running jobs.

    Returns True when a worker restart happened. A worker that was never started, or one that is stopping, is left alone.
    """
    restarted = False
    j = ctx.janitor
    if j is not None and j.ident is not None and not j.is_alive() and not j.stopping.is_set():
        if _restart_ready(ctx, "janitor"):
            new_j = Janitor(ctx.store, interval=j.interval, home=j.home, housekeeping_s=j.housekeeping_s,
                            coord_lock=getattr(j, "coord_lock", None))
            ctx.janitor = new_j
            ctx.worker.janitor = new_j
            ctx.store.add_event("alert", "janitor_restarted", "janitor thread died; restarted")
            log("janitor thread died: restarted")
            new_j.start()
    old = ctx.worker
    if old.ident is None or old.is_alive() or old.stopping.is_set():
        return restarted
    if not _restart_ready(ctx, "worker"):
        return False
    new = Worker(ctx.store, ctx.home / "logs", janitor=janitor if janitor is not None else ctx.janitor)
    new.inherit_from(old)
    ctx.worker = new
    ctx.store.add_event("alert", "worker_restarted",
                        "worker thread died; a new worker took over its running jobs",
                        {"running": sorted(old.active)})
    log("worker thread died: restarted, keeping running jobs " + str(sorted(old.active)))
    new.start()
    return True


def start_listener(addr: str, port: int, ctx: Context, servers: list | None = None,
                   stop: threading.Event | None = None,
                   bound: threading.Event | None = None) -> None:  # pragma: no cover (run by test_deploy's daemons)
    """Bind in the background and retry, so a tailnet address that appears late still works."""
    def run() -> None:
        while stop is None or not stop.is_set():
            try:
                server = DGXQServer((addr, port), Handler, ctx)
            except OSError as exc:
                log(f"cannot bind {addr}:{port} ({exc}); retrying in 5s")
                if stop is not None:
                    stop.wait(5)
                else:
                    time.sleep(5)
                continue
            if servers is not None:
                servers.append(server)
            if bound is not None:
                bound.set()
            log(f"listening on {addr}:{port}")
            server.serve_forever()
            return

    threading.Thread(target=run, daemon=True, name=f"dgxq-http-{addr}").start()


def serve(bind: list[str], port: int) -> None:  # pragma: no cover (run by test_deploy's daemons)
    home = home_dir()
    store, recovery = open_store(home)
    janitor = Janitor(store, home=home)
    worker = Worker(store, home / "logs", janitor=janitor)
    ctx = Context(store, worker, load_or_create_token(), bind, janitor=janitor, home=home)
    if recovery.get("recovered"):
        log(f"queue database was corrupt; recovered (moved aside: {recovery['moved_aside']})")
    store.on_event = webhook.notifier()
    janitor.start()
    worker.start()

    stop = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())

    servers: list[DGXQServer] = []
    any_bound = threading.Event()
    for addr in bind:
        start_listener(addr, port, ctx, servers=servers, stop=stop, bound=any_bound)

    def supervise() -> None:
        # Keeps worker and janitor alive and tells systemd we are healthy. A hung daemon stops sending WATCHDOG=1,
        # so systemd restarts it (WatchdogSec in deploy/dgxq.service).
        while not stop.is_set():
            try:
                supervise_once(ctx)
                current = ctx.worker
                j = ctx.janitor
                j_ok = j is None or j.is_alive()
                # Freshness window must stay below WatchdogSec (300s). wait_for also advances last_tick.
                if current.is_alive() and j_ok and time.monotonic() - current.last_tick < 120:
                    sdnotify.notify("WATCHDOG=1")
            except Exception as exc:  # the supervisor must not die quietly either
                log(f"supervisor error: {exc!r}")
            stop.wait(5)

    threading.Thread(target=supervise, daemon=True, name="dgxq-supervisor").start()
    # Wait briefly for at least one listener socket to bind before reporting READY=1 to systemd.
    any_bound.wait(timeout=10.0)
    sdnotify.notify("READY=1")
    log(f"dgxq {__version__} up, state in {home}")
    stop.wait()
    log("stopping")
    sdnotify.notify("STOPPING=1")
    for srv in list(servers):
        try:
            srv.shutdown()
            srv.server_close()
        except Exception:
            pass
    if ctx.janitor is not None:
        ctx.janitor.stop()
    ctx.worker.stop()
    ctx.worker.join(timeout=TERM_GRACE_FOR_STOP)
