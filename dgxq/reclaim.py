"""Host disk reclaim: safe Docker/cache tier, bakeoff/ephemeral models, stage TTL, orphan sweep."""

from __future__ import annotations

import glob as globmod
import os
import re
import shutil
import subprocess
import time
from pathlib import Path

from . import hostdisk, ollama, usage_ledger


ANON_VOL = re.compile(r"^[0-9a-f]{64}$")


def _env_float(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, default))
    except ValueError:
        return default


def stage_ttl_s() -> float:
    return max(0.0, _env_float("DGXQ_STAGE_TTL_D", 7.0) * 86400.0)


def safe_every_s() -> float:
    return max(0.0, _env_float("DGXQ_RECLAIM_SAFE_EVERY_H", 24.0) * 3600.0)


def safe_cooldown_s() -> float:
    return max(0.0, _env_float("DGXQ_RECLAIM_SAFE_COOLDOWN_H", 6.0) * 3600.0)


def model_cooldown_s() -> float:
    return max(0.0, _env_float("DGXQ_RECLAIM_MODEL_COOLDOWN_H", 12.0) * 3600.0)


def stage_globs() -> list[str]:
    raw = os.environ.get(
        "DGXQ_RECLAIM_STAGE_GLOBS",
        "~/bom-eval/*-stage:~/vlm_bench/quant_bench:~/vlm_bench/gguf:~/vlm_bench/hf_cache",
    )
    return [p for p in raw.split(":") if p.strip()]


def log_dirs() -> list[str]:
    raw = os.environ.get("DGXQ_RECLAIM_LOG_DIRS", "~/supermimic_vibed/logs")
    return [p for p in raw.split(":") if p.strip()]


def _expand(p: str) -> Path:
    return Path(os.path.expanduser(p))


def _run(argv: list[str], timeout: float = 120.0) -> tuple[int, str]:
    try:
        out = subprocess.run(argv, capture_output=True, text=True, timeout=timeout)
        return out.returncode, (out.stdout or "") + (out.stderr or "")
    except (OSError, subprocess.TimeoutExpired) as exc:
        return 1, str(exc)


def _dir_mb(path: Path) -> float:
    if not path.exists():
        return 0.0
    total = 0
    if path.is_file():
        try:
            return path.stat().st_size / (1024 * 1024)
        except OSError:
            return 0.0
    for root, _dirs, files in os.walk(path, followlinks=False):
        for name in files:
            try:
                total += (Path(root) / name).lstat().st_size
            except OSError:
                pass
    return total / (1024 * 1024)


def _rm_tree(path: Path, *, use_docker: bool = True) -> dict:
    """Remove a path; fall back to alpine bind-mount wipe for root-owned trees."""
    result = {"path": str(path), "ok": False, "method": None, "error": None}
    if not path.exists():
        result["ok"] = True
        result["method"] = "missing"
        return result
    try:
        if path.is_file() or path.is_symlink():
            path.unlink()
        else:
            shutil.rmtree(path)
        result["ok"] = True
        result["method"] = "unlink"
        return result
    except OSError as exc:
        result["error"] = str(exc)
    if not use_docker:
        return result
    parent = path.parent
    name = path.name
    code, out = _run([
        "docker", "run", "--rm",
        "-v", f"{parent}:/parent",
        "alpine:3.20", "rm", "-rf", f"/parent/{name}",
    ], timeout=600.0)
    if code == 0:
        result["ok"] = True
        result["method"] = "docker"
        result["error"] = None
    else:
        result["error"] = out.strip()[:300] or result["error"]
    return result


def plan_safe(*, home: Path | None = None) -> list[dict]:
    """Candidates for the safe tier (no model deletes)."""
    items = []
    items.append({"tier": "safe", "action": "docker_builder_prune", "detail": "docker builder prune -af"})
    items.append({"tier": "safe", "action": "docker_image_prune", "detail": "docker image prune -f"})
    items.append({"tier": "safe", "action": "docker_anon_volumes",
                  "detail": "remove unused anonymous (64-hex) volumes; keep named plato-privacy*"})
    for rel in ("~/.cache/pip", "~/.local/share/Trash"):
        p = _expand(rel)
        if p.exists():
            items.append({"tier": "safe", "action": "rm_tree", "path": str(p),
                          "est_mb": round(_dir_mb(p), 1)})
    for rel in log_dirs():
        p = _expand(rel)
        if p.exists():
            items.append({"tier": "safe", "action": "rm_tree", "path": str(p),
                          "est_mb": round(_dir_mb(p), 1)})
    for rel in ("/usr/share/ollama/.ollama/cache", "~/.ollama/cache"):
        p = _expand(rel)
        if p.exists():
            items.append({"tier": "safe", "action": "rm_tree", "path": str(p),
                          "est_mb": round(_dir_mb(p), 1), "detail": "ollama cache only"})
    return items


def plan_stage_ttl(store, *, now: float | None = None) -> list[dict]:
    now = time.time() if now is None else now
    ttl = stage_ttl_s()
    items = []
    if ttl <= 0:
        return items
    for pattern in stage_globs():
        for match in globmod.glob(os.path.expanduser(pattern)):
            path = Path(match)
            if not path.exists():
                continue
            if usage_ledger.hard_keep_path(str(path)) or usage_ledger.is_protected(
                    store, key=str(path), kind="path", now=now):
                continue
            try:
                age = now - path.stat().st_mtime
            except OSError:
                continue
            if age < ttl:
                continue
            items.append({"tier": "stage_ttl", "action": "rm_tree", "path": str(path),
                          "est_mb": round(_dir_mb(path), 1), "age_d": round(age / 86400.0, 1)})
    return items


def plan_bakeoff_models(store, job: dict, models: list[str], *, now: float | None = None) -> list[dict]:
    """Models used by a finished bakeoff/ephemeral pull that are not protected."""
    now = time.time() if now is None else now
    items = []
    for name in models:
        if not name:
            continue
        if usage_ledger.is_protected(store, key=name, kind="ollama", now=now):
            items.append({"tier": "bakeoff", "action": "keep", "model": name,
                          "reason": "pinned_or_shared"})
            continue
        items.append({"tier": "bakeoff", "action": "ollama_rm", "model": name})
    return items


def plan_orphans(store, *, now: float | None = None) -> list[dict]:
    """Cold unpinned Ollama tags with no recent non-bakeoff use."""
    now = time.time() if now is None else now
    grace = usage_ledger.grace_days() * 86400.0
    items = []
    seen = set()
    for url in ollama.endpoints():
        installed = ollama.available(url) or {}
        for name in installed:
            if not name or name in seen:
                continue
            seen.add(name)
            if usage_ledger.is_protected(store, key=name, kind="ollama", now=now):
                continue
            row = usage_ledger.get(store, "ollama", name)
            if not row:
                # Never seen in ledger: skip — too aggressive for production Ollama stores.
                continue
            last = float(row.get("last_used") or 0)
            if grace > 0 and (now - last) < grace:
                continue
            if int(row.get("non_bakeoff_count") or 0) > 0:
                last_nb = row.get("last_non_bakeoff")
                if last_nb is not None and (now - float(last_nb)) <= usage_ledger.keep_days() * 86400:
                    continue
            items.append({"tier": "orphan", "action": "ollama_rm", "model": name, "url": url})
    return items


def build_plan(store, *, home: Path | None = None, include_safe: bool = True,
               include_stage: bool = True, include_orphans: bool = False,
               bakeoff_job: dict | None = None, bakeoff_models: list[str] | None = None,
               now: float | None = None) -> dict:
    now = time.time() if now is None else now
    home = Path(home) if home else Path(os.environ.get("DGXQ_HOME") or Path.home() / ".local" / "state" / "dgxq")
    stats = hostdisk.disk_stats(home)
    items = []
    if include_safe:
        items.extend(plan_safe(home=home))
    if include_stage:
        items.extend(plan_stage_ttl(store, now=now))
    if bakeoff_job is not None:
        models = bakeoff_models or usage_ledger.models_from_job(bakeoff_job)
        items.extend(plan_bakeoff_models(store, bakeoff_job, models, now=now))
    if include_orphans:
        items.extend(plan_orphans(store, now=now))
    delete = [i for i in items if i.get("action") not in ("keep",)]
    keep = [i for i in items if i.get("action") == "keep"]
    est = sum(float(i.get("est_mb") or 0) for i in delete)
    return {
        "disk": stats,
        "level": hostdisk.level(home),
        "items": items,
        "delete": delete,
        "keep": keep,
        "est_mb": round(est, 1),
        "dry_run": True,
    }


def apply_plan(store, plan: dict, *, dry_run: bool = True) -> dict:
    """Execute reclaim items. Safe for tests when dry_run=True (no side effects)."""
    before = hostdisk.disk_stats(Path(os.environ.get("DGXQ_HOME") or Path.home() / ".local" / "state" / "dgxq"))
    report = {"dry_run": dry_run, "deleted": [], "kept": [], "errors": [], "skipped": [],
              "before": before, "reclaimed_mb": 0.0}
    if dry_run:
        report["deleted"] = [i for i in plan.get("delete") or []]
        report["kept"] = plan.get("keep") or []
        report["est_mb"] = plan.get("est_mb")
        return report

    for item in plan.get("items") or []:
        action = item.get("action")
        if action == "keep":
            report["kept"].append(item)
            continue
        if action == "docker_builder_prune":
            code, out = _run(["docker", "builder", "prune", "-af"], timeout=600)
            (report["deleted"] if code == 0 else report["errors"]).append({**item, "ok": code == 0, "out": out[:200]})
        elif action == "docker_image_prune":
            code, out = _run(["docker", "image", "prune", "-f"], timeout=300)
            (report["deleted"] if code == 0 else report["errors"]).append({**item, "ok": code == 0, "out": out[:200]})
        elif action == "docker_anon_volumes":
            code, out = _run(["docker", "volume", "ls", "-q"], timeout=60)
            removed = 0
            if code == 0:
                for vol in out.splitlines():
                    vol = vol.strip()
                    if not ANON_VOL.match(vol):
                        continue
                    if _run(["docker", "volume", "rm", vol], timeout=60)[0] == 0:
                        removed += 1
            report["deleted"].append({**item, "ok": True, "removed": removed})
        elif action == "rm_tree":
            path = Path(item["path"])
            mb = _dir_mb(path)
            result = _rm_tree(path)
            entry = {**item, **result, "est_mb": round(mb, 1)}
            if result["ok"]:
                report["deleted"].append(entry)
                report["reclaimed_mb"] += mb
            else:
                report["errors"].append(entry)
        elif action == "ollama_rm":
            model = item["model"]
            ok = False
            for url in ollama.endpoints():
                # Prefer HTTP API delete
                try:
                    import json
                    import urllib.request
                    req = urllib.request.Request(
                        url.rstrip("/") + "/api/delete",
                        data=json.dumps({"model": model}).encode(),
                        headers={"Content-Type": "application/json"},
                        method="DELETE",
                    )
                    with urllib.request.urlopen(req, timeout=60) as resp:
                        ok = 200 <= resp.status < 300 or resp.status == 404
                except Exception:
                    code, _ = _run(["ollama", "rm", model], timeout=120)
                    ok = code == 0 or ok
                if ok:
                    break
            entry = {**item, "ok": ok}
            (report["deleted"] if ok else report["errors"]).append(entry)
        else:
            report["skipped"].append(item)

    after = hostdisk.disk_stats(Path(os.environ.get("DGXQ_HOME") or Path.home() / ".local" / "state" / "dgxq"))
    report["after"] = after
    if before.get("free_mb") is not None and after.get("free_mb") is not None:
        report["reclaimed_mb"] = max(report["reclaimed_mb"],
                                     round(after["free_mb"] - before["free_mb"], 1))
    return report


def reclaim_after_job(store, job: dict, *, home: Path | None = None) -> dict | None:
    """Post-job bakeoff / ephemeral-pull reclaim. Returns report or None if nothing to do."""
    bakeoff = bool(job.get("bakeoff"))
    ephemeral_pull = bool(job.get("label", "").startswith("pull:")) and not bool(job.get("keep_model"))
    if not bakeoff and not ephemeral_pull:
        return None
    models = usage_ledger.models_from_job(job)
    if not models:
        return None
    # Record ledger first so shared detection for concurrent jobs is accurate
    usage_ledger.record_job_models(store, job, models)
    plan = build_plan(store, home=home, include_safe=False, include_stage=False,
                      include_orphans=False, bakeoff_job=job, bakeoff_models=models)
    if not any(i.get("action") == "ollama_rm" for i in plan.get("items") or []):
        return {"dry_run": False, "deleted": [], "kept": plan.get("keep") or [], "skipped": True}
    return apply_plan(store, plan, dry_run=False)


def auto_reclaim(store, home: Path, *, force_safe: bool = False, force_orphans: bool = False,
                 bench_running: bool = False) -> dict | None:
    """Janitor entry: schedule/warn/refuse driven reclaim. None when cooldown says skip."""
    now = store.clock()
    lvl = hostdisk.level(home)
    last_safe = store.kv_get("reclaim_safe_at")
    last_safe_t = float(last_safe) if last_safe is not None else None
    every, cool = safe_every_s(), safe_cooldown_s()

    want_safe = False
    if force_safe or lvl in ("refuse", "kill"):
        want_safe = True
    elif lvl == "warn":
        if last_safe_t is None or cool <= 0 or now - last_safe_t >= cool:
            want_safe = True
    elif every > 0 and (last_safe_t is None or now - last_safe_t >= every):
        want_safe = True

    want_orphans = force_orphans or lvl in ("refuse", "kill")
    if want_orphans and bench_running:
        want_orphans = False
    if want_orphans:
        last_m = store.kv_get("reclaim_model_at")
        cool_m = model_cooldown_s()
        if last_m is not None and cool_m > 0 and now - float(last_m) < cool_m and not force_orphans:
            want_orphans = False

    if not want_safe and not want_orphans:
        return None

    plan = build_plan(store, home=home, include_safe=want_safe, include_stage=want_safe,
                      include_orphans=want_orphans)
    report = apply_plan(store, plan, dry_run=False)
    if want_safe:
        store.kv_set("reclaim_safe_at", str(now))
    if want_orphans:
        store.kv_set("reclaim_model_at", str(now))
    report["level"] = lvl
    report["triggers"] = {"safe": want_safe, "orphans": want_orphans}
    return report
