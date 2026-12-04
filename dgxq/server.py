"""dgxq daemon: HTTP API over the job store, plus the single-slot worker."""

from __future__ import annotations

import hmac
import json
import os
import re
import secrets
import signal
import socket
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

from . import CAPABILITIES, __version__
from .store import TERMINAL, Store
from . import (auth, capture, durable, ergonomics, models, notify, ollama, preflight, reaper, reservations,
               sdnotify, sessions, stacks, usage, webhook, workspace)
from .recovery import open_store
from .reaper import Janitor
from .worker import Worker, log

MAX_BODY = 1 << 20
KINDS = ("gpu", "bench", "light")
MAX_LOG_CHUNK = 1 << 20
ENV_KEY = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def home_dir() -> Path:
    return Path(os.environ.get("DGXQ_HOME") or Path.home() / ".local" / "state" / "dgxq")


def token_path() -> Path:
    return Path(os.environ.get("DGXQ_TOKEN_FILE") or Path.home() / ".config" / "dgxq" / "token")


def load_or_create_token() -> str:
    path = token_path()
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w") as handle:
            handle.write(secrets.token_hex(32) + "\n")
    return path.read_text().strip()


class Context:
    def __init__(self, store: Store, worker: Worker, token: str, bind: list[str], janitor=None, home=None):
        self.store = store
        self.worker = worker
        self.token = token
        self.bind = bind
        self.janitor = janitor
        self.home = home
        self.started_at = time.time()


IDEM_WINDOW_S = 24 * 3600.0


def _env(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, default))
    except ValueError:
        return default


MODEL_OK = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/-]{0,199}$")


def validate_submission(body: dict) -> dict:
    session_spec = body.get("session")
    argv = body.get("argv")
    if session_spec is not None and not argv:
        argv = ["dgxq-session"]
    if not isinstance(argv, list) or not argv or not all(isinstance(a, str) for a in argv):
        raise ValueError("argv must be a non-empty list of strings")
    env = body.get("env") or {}
    if not isinstance(env, dict) or not all(
        isinstance(k, str) and ENV_KEY.match(k) and isinstance(v, str) for k, v in env.items()
    ):
        raise ValueError("env must map valid names to strings")
    cwd = body.get("cwd")
    if cwd is not None and not isinstance(cwd, str):
        raise ValueError("cwd must be a string")
    timeout = body.get("timeout")
    if timeout is not None:
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout <= 0:
            raise ValueError("timeout must be a positive number of seconds")
    try:
        priority = int(body.get("priority") or 0)
    except (TypeError, ValueError):
        raise ValueError("priority must be an integer") from None
    kind = body.get("kind") or "gpu"
    if kind not in KINDS:
        raise ValueError(f"kind must be one of {', '.join(KINDS)}")
    # A bench is always timed: its power numbers are the point of running it.
    clean = {"argv": argv, "env": env, "cwd": cwd, "timeout": timeout, "priority": priority,
             "timed": bool(body.get("timed")) or kind == "bench", "kind": kind,
             "check_only": bool(body.get("check"))}  # checked again when the job reaches the front of the queue
    allow_noisy = bool(body.get("allow_noisy"))
    if allow_noisy and kind != "bench":
        raise ValueError("allow_noisy only applies to bench jobs")
    clean["allow_noisy"] = allow_noisy
    bench_wait = body.get("bench_wait")
    if bench_wait is not None:
        if kind != "bench":
            raise ValueError("bench_wait only applies to bench jobs")
        if isinstance(bench_wait, bool) or not isinstance(bench_wait, (int, float)) or bench_wait < 0:
            raise ValueError("bench_wait must be a number of seconds, 0 or more")
    clean["bench_wait"] = bench_wait
    expect_count = body.get("expect_count")
    if expect_count is not None and (isinstance(expect_count, bool) or not isinstance(expect_count, int)
                                     or expect_count < 0):
        raise ValueError("expect_count must be a whole number, 0 or more")
    clean["expect_count"] = expect_count
    inputs = body.get("require_inputs") or []
    if not isinstance(inputs, list) or not all(isinstance(i, str) and i for i in inputs):
        raise ValueError("require_inputs must be a list of 'path' or 'path:sha256' strings")
    clean["require_inputs"] = inputs
    stall = body.get("stall_timeout")
    if stall is not None and (isinstance(stall, bool) or not isinstance(stall, (int, float)) or stall <= 0):
        raise ValueError("stall_timeout must be a positive number of seconds")
    clean["stall_timeout"] = stall
    idem = body.get("idem_key")
    if idem is not None and (not isinstance(idem, str) or not idem or len(idem) > 128):
        raise ValueError("idem_key must be a non-empty string of at most 128 characters")
    clean["idem_key"] = idem
    for key, low in (("lease_s", "lease_s must be a positive number of seconds"),
                     ("max_wait", "max_wait must be a positive number of seconds")):
        value = body.get(key)
        if value is not None and (isinstance(value, bool) or not isinstance(value, (int, float)) or value <= 0):
            raise ValueError(low)
        clean[key] = value
    clean["lease_s"] = clean["lease_s"] or 0
    after = body.get("after_ids")
    if after is not None and (not isinstance(after, list) or len(after) > 20 or not all(
            isinstance(i, int) and not isinstance(i, bool) and i > 0 for i in after)):
        raise ValueError("after_ids must be a list of up to 20 job ids")
    clean["after_ids"] = after or None
    keep = body.get("keep_warm")
    if keep is not None and (isinstance(keep, bool) or not isinstance(keep, (int, float)) or not 0 <= keep <= 86400):
        raise ValueError("keep_warm must be between 0 and 86400 seconds")
    clean["keep_warm"] = float(keep or 0)
    checkout = body.get("checkout")
    requirements = body.get("requirements")
    if checkout is not None:
        if not isinstance(checkout, dict):
            raise ValueError("checkout must be an object with repo and ref or pr")
        checkout = {"repo": checkout.get("repo"), "ref": checkout.get("ref"), "pr": checkout.get("pr")}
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
    if session_spec is not None:
        if clean["kind"] != "gpu":
            raise ValueError("a session runs in the gpu lane (cannot combine with --bench or --no-gpu)")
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
    clean["resumable"] = resumable
    clean["max_attempts"] = max_attempts
    for key in ("project", "owner", "label", "model", "ollama_url"):
        value = body.get(key)
        if value is not None and not isinstance(value, str):
            raise ValueError(f"{key} must be a string")
        clean[key] = value
    return clean


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "dgxq/" + __version__

    @property
    def ctx(self) -> Context:
        return self.server.ctx  # type: ignore[attr-defined]

    def log_message(self, fmt, *args):  # keep the journal quiet
        pass

    def send_json(self, code: int, payload, headers: dict | None = None) -> None:
        body = json.dumps(payload).encode()
        if getattr(self, "_method", "GET") != "GET" and self.ctx.home is not None:
            # Written before the reply, so a client that has its answer can rely on the audit line being there.
            who, _admin = self.who()
            durable.append_jsonl(Path(self.ctx.home) / "audit.jsonl", {
                "ts": time.time(), "who": who, "method": self._method, "path": self.path, "status": code})
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(body)

    def authorized(self) -> bool:
        header = self.headers.get("Authorization", "")
        supplied = header[7:] if header.startswith("Bearer ") else ""
        if hmac.compare_digest(supplied.encode(), self.ctx.token.encode()):
            self._who = ("admin", True)
            return True
        name = auth.identify(self.ctx.home, supplied)
        if name:
            self._who = (name, False)
            return True
        return False

    def who(self) -> tuple[str, bool]:
        return self._who or ("unauthenticated", False)

    def submit_job(self, body: dict) -> None:
        """Idempotent, quota- and rate-limited submission. The same idem_key from the same owner returns the job it
        already made, so a retried request cannot queue a duplicate."""
        store = self.ctx.store
        owner = body.get("owner")
        now = store.clock()
        key = body.get("idem_key")
        if key:
            prior = store.find_idem(owner, key, now - IDEM_WINDOW_S)
            if prior:
                return self.send_json(200, {**prior, "replayed": True})
        quota = int(_env("DGXQ_MAX_QUEUED_PER_OWNER", 50))
        queued = store.count_queued_by_owner(owner)
        if queued >= quota:
            return self.send_json(429, {"error": f"owner {owner or 'anon'} has {queued} queued jobs; quota is {quota}"},
                                  headers={"Retry-After": "60"})
        rate = int(_env("DGXQ_MAX_SUBMITS_PER_MIN", 60))
        recent = store.submits_since(owner, now - 60)
        if recent >= rate:
            return self.send_json(429, {"error": f"owner {owner or 'anon'} submitted {recent} jobs in the last "
                                                 f"minute; limit is {rate}"}, headers={"Retry-After": "60"})
        job_id = store.submit(**body)
        self.ctx.worker.wake.set()
        return self.send_json(201, store.get(job_id))

    def read_json(self) -> dict:
        length = int(self.headers.get("Content-Length") or 0)
        if length > MAX_BODY:
            raise ValueError("request body too large")
        data = json.loads(self.rfile.read(length) or b"{}")
        if not isinstance(data, dict):
            raise ValueError("body must be a JSON object")
        return data

    def do_GET(self) -> None:
        self.route("GET")

    def do_POST(self) -> None:
        self.route("POST")

    def route(self, method: str) -> None:
        self._method = method
        self._who = None
        url = urlparse(self.path)
        path = url.path.rstrip("/") or "/"
        query = parse_qs(url.query)
        if method == "GET" and path == "/dashboard":
            return self.send_text(200, ergonomics.DASHBOARD, "text/html; charset=utf-8")
        if method == "GET" and path == "/healthz":
            worker = self.ctx.worker
            tick_age = time.monotonic() - worker.last_tick
            alive = worker.is_alive()
            return self.send_json(200 if alive and tick_age < 60 else 503, {
                "ok": alive and tick_age < 60, "version": __version__, "worker_alive": alive,
                "last_tick_age_s": round(tick_age, 1), "control": self.ctx.store.control_state()})
        if not self.authorized():
            return self.send_json(401, {"error": "unauthorized"})
        store = self.ctx.store
        if method == "GET" and path == "/metrics":
            return self.send_text(200, ergonomics.prometheus(store, self.ctx.worker, self.ctx.janitor),
                                  "text/plain; version=0.0.4")
        try:
            if method == "GET" and path == "/v1/status":
                running = store.running()
                return self.send_json(200, {
                    "running": next(iter(running), None),
                    "running_all": running,
                    "lanes": store.lanes(),
                    "control": store.control_state(),
                    "hold": store.hold(),
                    "reservations": reservations.listing(store),
                    "queued": self._queued_with_eta(),
                    "recent": store.recent(5),
                    "daemon": {"version": __version__, "capabilities": list(CAPABILITIES),
                               "host": socket.gethostname(),
                               "bind": self.ctx.bind, "started_at": self.ctx.started_at},
                })
            if method == "POST" and path == "/v1/jobs":
                body = self.read_json()
                name, admin = self.who()
                if not admin:
                    body["owner"] = name  # an owner token cannot submit as someone else
                clean = validate_submission(body)
                if body.get("check") or body.get("dry_run"):
                    problems = preflight.check(clean)
                    if body.get("dry_run"):
                        return self.send_json(200, {"dry_run": True, "ok": not problems, "problems": problems})
                    if problems:
                        return self.send_json(422, {"error": "preflight failed: " + "; ".join(problems),
                                                    "problems": problems})
                return self.submit_job(clean)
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
                action = self.read_json().get("action")
                target = {"pause": "paused", "drain": "draining", "resume": "open"}.get(action)
                if target is None:
                    raise ValueError("action must be pause, drain or resume")
                return self.send_json(200, {"control": store.set_control(target)})
            if method == "GET" and path == "/v1/free":
                from . import freeness
                return self.send_json(200, freeness.report(store))
            if method == "POST" and path == "/v1/hold":
                name, admin = self.who()
                if not admin:
                    return self.send_json(403, {"error": "holds need the admin token"})
                body = self.read_json()
                if body.get("action") == "release":
                    return self.send_json(200, {"released": store.release_hold()})
                seconds = float(body.get("seconds") or 0)
                if not 0 < seconds <= 7 * 86400:
                    raise ValueError("hold seconds must be more than 0 and at most 7 days")
                return self.send_json(200, {"hold": store.set_hold(body.get("reason"), seconds, by=name)})
            if method == "POST" and path == "/v1/stop-all":
                _, admin = self.who()
                if not admin:
                    return self.send_json(403, {"error": "stop-all needs the admin token"})
                body = self.read_json()
                timeout = min(300.0, max(0.0, float(body.get("timeout") or 45)))
                return self.send_json(200, stop_all(store, self.ctx.janitor,
                                                    cleanup=bool(body.get("cleanup")), timeout=timeout))
            if method == "POST" and path == "/v1/boot/ack":
                return self.send_json(200, {"cleared": self.ctx.worker.boot.ack()})
            if method == "GET" and path == "/v1/doctor":
                from . import doctor
                return self.send_json(200, doctor.report(store, self.ctx.home or home_dir(),
                                                         worker=self.ctx.worker, janitor=self.ctx.janitor))
            if method == "GET" and path == "/v1/events":
                limit = int(query.get("limit", ["50"])[0])
                since = float(query.get("since", ["0"])[0])
                if query.get("all", ["0"])[0] in ("1", "true"):
                    return self.send_json(200, {"events": store.events(since=since, limit=limit)})
                # job_finished and queue_empty are routine traffic: one per job would bury the alerts.
                rows = [e for e in store.events(since=since, limit=limit * 20 + 200)
                        if e["kind"] not in notify.ROUTINE_KINDS]
                return self.send_json(200, {"events": rows[:limit]})
            if method == "GET" and path == "/v1/reservations":
                return self.send_json(200, {"reservations": reservations.listing(store)})
            if method == "POST" and path == "/v1/reserve":
                body = self.read_json()
                name, admin = self.who()
                if body.get("action") == "release":
                    try:
                        released = reservations.release(store, int(body.get("id")), by=name, admin=admin)
                    except PermissionError as exc:
                        return self.send_json(403, {"error": str(exc)})
                    self.ctx.worker.wake.set()
                    return self.send_json(200, {"id": body.get("id"), "released": released})
                owner = body.get("owner") if admin and body.get("owner") else name
                booking = reservations.create(store, owner, body.get("seconds") or 0, body.get("reason"),
                                              start_in=body.get("start_in") or 0, by=name, admin=admin)
                return self.send_json(201, booking)
            if method == "GET" and path == "/v1/usage":
                now = store.clock()
                since = notify.parse_since(query.get("since", ["7d"])[0], now)
                return self.send_json(200, usage.build(store, since, now, query.get("by", ["project"])[0]))
            if method == "GET" and path == "/v1/models":
                return self.send_json(200, models.inventory(store))
            if method == "GET" and path == "/v1/fit":
                model = query.get("model", [""])[0]
                if not MODEL_OK.match(model):
                    raise ValueError("model must be a model name such as qwen3.5:122b")
                url = query.get("url", [None])[0]
                if url and url.rstrip("/") not in ollama.endpoints():
                    raise ValueError("url must be one of the daemon's Ollama endpoints")
                extra = float(query.get("extra_mb", ["0"])[0])
                if not 0 <= extra <= 10_000_000:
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
                package_dir = str(Path(__file__).resolve().parent.parent)
                job = {"argv": [sys.executable, "-m", "dgxq.pull", url.rstrip("/"), model], "label": f"pull:{model}",
                       "kind": "light", "model": None, "project": "dgxq", "cwd": None,
                       "env": {"PYTHONPATH": package_dir}, "stall_timeout": 600.0,
                       "owner": body.get("owner") if admin else name, "priority": int(body.get("priority") or 0),
                       "timeout": float(body.get("timeout") or 6 * 3600)}
                return self.submit_job(validate_submission(job))
            if method == "GET" and path == "/v1/stacks":
                return self.send_json(200, {"stacks": stacks.listing(self.ctx.home or home_dir(), store)})
            if method == "GET" and path == "/v1/digest":
                who_name, _ = self.who()
                text = query.get("since", [""])[0]
                if text == "last":
                    seen = store.kv_get(notify.seen_key(who_name))
                    since_ts = float(seen) if seen else notify.parse_since("12h", store.clock())
                else:
                    since_ts = notify.parse_since(text or "12h", store.clock())
                owner = query.get("owner", [None])[0]
                report = notify.digest(store, since_ts, owner=owner)
                if query.get("mark", ["0"])[0] in ("1", "true"):
                    store.kv_set(notify.seen_key(who_name), report["until"])
                return self.send_json(200, report)
            if method == "GET" and path == "/v1/pins":
                return self.send_json(200, {"pins": [{"url": u, "model": m} for u, m in reaper.pins(store)]})
            if method == "POST" and path == "/v1/pins":
                body = self.read_json()
                model = body.get("model")
                if not isinstance(model, str) or not model:
                    raise ValueError("model must be a non-empty string")
                url = body.get("url") or (ollama.endpoints() or [None])[0]
                if not url or not isinstance(url, str):
                    raise ValueError("no Ollama endpoint configured (set DGXQ_OLLAMA_URLS or pass url)")
                if body.get("action") == "unpin":
                    reaper.unpin(store, url, model)
                elif body.get("action") in (None, "pin"):
                    reaper.pin(store, url, model)
                else:
                    raise ValueError("action must be pin or unpin")
                return self.send_json(200, {"url": url, "model": model, "pinned": body.get("action") != "unpin"})
            if method == "GET" and path == "/v1/jobs":
                limit = int(query.get("limit", ["20"])[0])
                project = query.get("project", [None])[0]
                state = query.get("state", [None])[0]
                text = (query.get("q", [None])[0] or "").lower()
                owner = query.get("owner", [None])[0]
                label = query.get("label", [None])[0]
                if query.get("finished", ["0"])[0] in ("1", "true"):
                    states = TERMINAL
                else:
                    states = (state,) if state else (*TERMINAL, "queued", "running")
                rows = store.recent(limit * 20 if text else limit, project, owner=owner, states=states, label=label)
                if text:
                    rows = [j for j in rows if text in (j["label"] or "").lower()
                            or text in " ".join(j["argv"]).lower() or text in (j["project"] or "").lower()]
                return self.send_json(200, {"jobs": rows[:limit]})
            match = re.fullmatch(r"/v1/jobs/(\d+)(/logs|/cancel|/heartbeat|/artifacts)?", path)
            if match:
                job_id = int(match.group(1))
                job = store.get(job_id)
                if job is None:
                    return self.send_json(404, {"error": f"no job {job_id}"})
                if match.group(2) is None and method == "GET":
                    return self.send_json(200, job)
                if match.group(2) == "/artifacts" and method == "GET":
                    rel = query.get("path", [None])[0]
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
                    return self.send_logs(job, int(query.get("offset", ["0"])[0]))
                name, admin = self.who()
                if match.group(2) == "/cancel" and method == "POST":
                    try:
                        state = store.request_cancel(job_id, owner=None if admin else name)
                    except PermissionError as exc:
                        return self.send_json(403, {"error": str(exc)})
                    self.ctx.worker.wake.set()
                    self.ctx.worker.session_wake.set()
                    return self.send_json(200, {"id": job_id, "state": state})
                if match.group(2) == "/heartbeat" and method == "POST":
                    if not admin and job.get("owner") not in (None, name):
                        return self.send_json(403, {"error": f"job {job_id} belongs to {job.get('owner')}"})
                    store.heartbeat(job_id)
                    return self.send_json(200, {"id": job_id, "heartbeat_at": store.get(job_id)["heartbeat_at"]})
            if path == "/v1/sessions" and method == "GET":
                limit = int(query.get("limit", ["20"])[0])
                rows = [j for j in store.recent(limit * 10, states=(*TERMINAL, "queued", "running"))
                        if j.get("session")][:limit]
                for row in rows:
                    row["steps"] = store.session_steps(row["id"])
                return self.send_json(200, {"sessions": rows})
            sm = re.fullmatch(r"/v1/sessions/(\d+)(/exec|/end|/steps/(\d+)(/logs)?)?", path)
            if sm:
                return self._handle_session(method, sm, query)
            return self.send_json(404, {"error": "not found"})
        except (ValueError, json.JSONDecodeError) as exc:
            return self.send_json(400, {"error": str(exc)})
        except Exception as exc:
            log(f"{method} {self.path}: {exc!r}")
            return self.send_json(500, {"error": "internal error"})

    def _queued_with_eta(self) -> list[dict]:
        store = self.ctx.store
        queued = store.queued()
        eta = ergonomics.queued_eta(store, store.running(), queued)
        for job in queued:
            job["eta_s"] = eta.get(job["id"])
        return queued

    def send_text(self, code: int, text: str, content_type: str) -> None:
        body = text.encode()
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _handle_session(self, method: str, match, query: dict) -> None:
        store = self.ctx.store
        job_id = int(match.group(1))
        job = store.get(job_id)
        if job is None or not job.get("session"):
            return self.send_json(404, {"error": f"no session {job_id}"})
        sub = match.group(2)
        if sub is None and method == "GET":
            return self.send_json(200, {**job, "steps": store.session_steps(job_id)})
        name, admin = self.who()
        if sub == "/end" and method == "POST":
            try:
                state = store.request_session_end(job_id, owner=None if admin else name, force=admin)
            except PermissionError as exc:
                return self.send_json(403, {"error": str(exc)})
            self.ctx.worker.wake.set()
            self.ctx.worker.session_wake.set()
            return self.send_json(200, {"id": job_id, "state": state})
        if sub == "/exec" and method == "POST":
            if not admin and job.get("owner") not in (None, name):
                return self.send_json(403, {"error": f"session {job_id} belongs to {job.get('owner')}"})
            if job["state"] != "running" or store.session_end_requested(job_id):
                return self.send_json(409, {"error": f"session {job_id} is not open (state={job['state']})"})
            sess = (job.get("metrics") or {}).get("session") or {}
            if not sess.get("ready"):
                return self.send_json(409, {"error": f"session {job_id} is still starting (wait until ready)"})
            body = self.read_json()
            clean = sessions.validate_step(body)
            step = store.add_session_step(job_id, clean["argv"], cwd=clean["cwd"],
                                          env=clean["env"], timeout=clean["timeout"])
            self.ctx.worker.session_wake.set()
            return self.send_json(201, step)
        if match.group(3) is not None and method == "GET":
            step_id = int(match.group(3))
            step = store.get_session_step(step_id)
            if step is None or step["job_id"] != job_id:
                return self.send_json(404, {"error": f"no step {step_id} in session {job_id}"})
            if match.group(4) == "/logs":
                return self._send_step_logs(step, int(query.get("offset", ["0"])[0]))
            return self.send_json(200, step)
        return self.send_json(404, {"error": "not found"})

    def _send_step_logs(self, step: dict, offset: int) -> None:
        path = Path(step["log_path"]) if step.get("log_path") else None
        data = b""
        if path is not None and path.exists():
            with open(path, "rb") as handle:
                handle.seek(max(offset, 0))
                data = handle.read(MAX_LOG_CHUNK)
        self.send_json(200, {
            "data": data.decode("utf-8", errors="replace"),
            "next": max(offset, 0) + len(data),
            "state": step["state"],
            "terminal": step["state"] in TERMINAL,
        })

    def send_logs(self, job: dict, offset: int) -> None:
        path = self.ctx.worker.log_path(job["id"])
        data = b""
        if path.exists():
            with open(path, "rb") as handle:
                handle.seek(max(offset, 0))
                data = handle.read(MAX_LOG_CHUNK)
        self.send_json(200, {
            "data": data.decode("utf-8", errors="replace"),
            "next": max(offset, 0) + len(data),
            "state": job["state"],
            "terminal": job["state"] in TERMINAL,
        })


def stop_all(store, janitor=None, cleanup: bool = False, timeout: float = 45.0) -> dict:
    """Cancel every queued job and every running job. With cleanup, wait up to timeout for running jobs to
    finish stopping, then run one janitor sweep (unload models, stop stray containers) if the box is empty."""
    cancelled = [j["id"] for j in store.queued() if store.request_cancel(j["id"], force=True) == "cancelled"]
    cancelling = [j["id"] for j in store.running() if store.request_cancel(j["id"], force=True) == "cancelling"]
    report = {"cancelled": cancelled, "cancelling": cancelling, "running_left": [], "cleanup": None}
    store.add_event("warn", "stop_all", f"stop-all: {len(cancelled)} queued and {len(cancelling)} running cancelled")
    if cleanup:
        end = time.time() + timeout
        while store.running() and time.time() < end:
            time.sleep(0.2)
        report["running_left"] = [j["id"] for j in store.running()]
        if janitor is not None and not report["running_left"]:
            report["cleanup"] = janitor.sweep(force=True)
    return report


def supervise_once(ctx: Context, janitor=None) -> bool:
    """If a started worker thread has died, replace it with a new worker that inherits the running jobs.

    Returns True when a restart happened. A worker that was never started, or one that is stopping, is left alone.
    """
    old = ctx.worker
    if old.ident is None or old.is_alive() or old.stopping.is_set():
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


def start_listener(addr: str, port: int, ctx: Context) -> None:  # pragma: no cover (run by test_deploy's daemons)
    """Bind in the background and retry, so a tailnet address that appears late still works."""
    def run() -> None:
        while True:
            try:
                server = ThreadingHTTPServer((addr, port), Handler)
            except OSError as exc:
                log(f"cannot bind {addr}:{port} ({exc}); retrying in 5s")
                time.sleep(5)
                continue
            server.daemon_threads = True
            server.ctx = ctx  # type: ignore[attr-defined]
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
    for addr in bind:
        start_listener(addr, port, ctx)

    stop = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())

    def supervise() -> None:
        # Keeps the worker alive and tells systemd we are healthy. A hung daemon stops sending WATCHDOG=1,
        # so systemd restarts it (WatchdogSec in deploy/dgxq.service).
        while not stop.is_set():
            try:
                supervise_once(ctx)
                current = ctx.worker
                if current.is_alive() and time.monotonic() - current.last_tick < 60:
                    sdnotify.notify("WATCHDOG=1")
            except Exception as exc:  # the supervisor must not die quietly either
                log(f"supervisor error: {exc!r}")
            stop.wait(5)

    threading.Thread(target=supervise, daemon=True, name="dgxq-supervisor").start()
    sdnotify.notify("READY=1")
    log(f"dgxq {__version__} up, state in {home}")
    stop.wait()
    log("stopping")
    sdnotify.notify("STOPPING=1")
    ctx.worker.stop()
    ctx.worker.join(timeout=TERM_GRACE_FOR_STOP)


TERM_GRACE_FOR_STOP = 25
