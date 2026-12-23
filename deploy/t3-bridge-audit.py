#!/usr/bin/env python3
"""Hourly T3 + Gemini Bridge audit & safe auto-restart helper.

Inspects:
1. Local services (`gemini-unified-bridge`, `gemini-task-probe`, `gemini-task-profile-watch`)
   and `http://127.0.0.1:8082/health`.
2. Recent journald errors (`gemini-unified-bridge.service`) in the lookback window.
3. Failed, non-archived, non-settled top-level T3 threads in `~/.t3/userdata/statev2.sqlite`
   (read-only) that use `gemini-bridge/*` and failed due to a bridge/Task error.

Actions (with `--apply`):
- Deduplicated per `(thread_id, run_id)` via `~/.local/state/gemini-unified-bridge/t3-audit-state.json`
  (never restarts the same failed run twice, never restarts a thread >3x in 6h, never touches
  delegated subagent threads or non-bridge failures).
- Restarts eligible failed top-level threads via `t3 thread send <threadId> ...` (queued) ONLY
  when the bridge is healthy and ready.
- Escalates unresolved/recurring bridge errors to `GEMINI_TASK_ALERT_THREAD` (deduped 2h) so
  the canonical bridge thread can fix root causes in code.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
import sqlite3
import subprocess
import sys
import urllib.request
from pathlib import Path

HOME = Path.home()
STATE_DIR = HOME / ".local/state/gemini-unified-bridge"
AUDIT_STATE_PATH = STATE_DIR / "t3-audit-state.json"
T3_DB = HOME / ".t3/userdata/statev2.sqlite"
T3_BIN = HOME / ".local/bin/t3"
HEALTH_URL = "http://127.0.0.1:8082/health"
SERVICES = (
    "gemini-unified-bridge.service",
    "gemini-task-probe.service",
    "gemini-task-profile-watch.service",
)
# Patterns indicating a bridge / Gemini Task failure (worth auto-restarting once healthy)
BRIDGE_ERROR_PATTERNS = (
    "no matching live task tool call",
    "all accounts cooling down",
    "task concurrency limit reached",
    "barderrorcode",
    "1095",
    "profile task",
    "proteus_task",
    "task generation error",
    "upstream error",
    "econnrefused",
    "socket hang up",
    "bad gateway",
    "service unavailable",
    "502",
    "503",
    "429",
    "gemini-bridge",
)
# Exclude errors that must NOT be blindly replayed without human/code intervention
NON_AUTO_RESTART_PATTERNS = (
    "outcome unknown",
    "do not replay",
    "context_length_exceeded",
    "context window",
    "blind replay of the same prompt is blocked",
    "check the signed-in task profile",
    "terms of service",
)


def now_utc() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def load_state() -> dict:
    try:
        data = json.loads(AUDIT_STATE_PATH.read_text())
        if isinstance(data, dict):
            return data
    except Exception:
        pass
    return {"restarted_runs": {}, "thread_restarts": {}, "last_escalation_ts": 0, "last_escalation_sig": ""}


def save_state(state: dict) -> None:
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    # Prune old entries (>7d)
    cutoff = int(now_utc().timestamp()) - 7 * 86400
    state["restarted_runs"] = {
        k: v for k, v in (state.get("restarted_runs") or {}).items() if isinstance(v, (int, float)) and v >= cutoff
    }
    state["thread_restarts"] = {
        tid: [t for t in ts if isinstance(t, (int, float)) and t >= cutoff]
        for tid, ts in (state.get("thread_restarts") or {}).items()
    }
    tmp = AUDIT_STATE_PATH.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=2, sort_keys=True))
    os.chmod(tmp, 0o600)
    tmp.replace(AUDIT_STATE_PATH)


def check_services() -> dict[str, str]:
    out: dict[str, str] = {}
    for unit in SERVICES:
        try:
            r = subprocess.run(
                ["systemctl", "--user", "is-active", unit],
                capture_output=True,
                text=True,
                timeout=5,
            )
            out[unit] = (r.stdout or r.stderr).strip() or f"rc={r.returncode}"
        except Exception as exc:
            out[unit] = f"error:{exc}"
    return out


def fetch_health() -> dict:
    try:
        with urllib.request.urlopen(HEALTH_URL, timeout=5) as resp:
            data = json.loads(resp.read().decode("utf-8", "replace"))
        accounts = [
            {
                "email": a.get("email"),
                "task_profile": a.get("task_profile"),
                "ready": a.get("ready"),
                "inflight": a.get("inflight"),
                "cooldown_secs": a.get("cooldown_secs"),
                "needs_reauth": a.get("needs_reauth"),
                "last_error": (a.get("last_error") or "")[:160] if a.get("last_error") else None,
            }
            for a in data.get("accounts") or []
        ]
        return {"ok": data.get("status") == "ok", "accounts": accounts}
    except Exception as exc:
        return {"ok": False, "error": str(exc)[:180], "accounts": []}


def scan_journal(hours: float) -> dict:
    since = f"{int(hours * 60)} minutes ago"
    try:
        r = subprocess.run(
            [
                "journalctl",
                "--user",
                "-u",
                "gemini-unified-bridge.service",
                "--since",
                since,
                "-o",
                "cat",
                "--no-pager",
            ],
            capture_output=True,
            text=True,
            timeout=15,
        )
    except Exception as exc:
        return {"error": str(exc)}
    ansi = re.compile(r"\x1b\[[0-9;]*m")
    counts = {
        "completed": 0,
        "failed_turns": 0,
        "queued_1095": 0,
        "target_detached": 0,
        "reattach_exhausted": 0,
        "handed_off_recovered": 0,
        "reattach_recovered": 0,
        "resumable_1095_recovered": 0,
        "client_cancelled": 0,
    }
    failure_reasons: dict[str, int] = {}
    for raw in r.stdout.splitlines():
        line = ansi.sub("", raw)
        if "Task final snapshot" in line:
            counts["completed"] += 1
        elif "Task initial dispatch hit 1095" in line:
            counts["queued_1095"] += 1
        elif "target detached" in line:
            counts["target_detached"] += 1
        elif "Task reattach budget exhausted" in line:
            counts["reattach_exhausted"] += 1
        elif "Recovered completed Task turn via hNvQHb" in line:
            if "resume hit 1095" in line:
                counts["resumable_1095_recovered"] += 1
            elif "handed off" in line:
                counts["handed_off_recovered"] += 1
            else:
                counts["reattach_recovered"] += 1
        elif "Gemini Task turn failed" in line:
            if "request cancelled by client" in line:
                counts["client_cancelled"] += 1
                continue
            counts["failed_turns"] += 1
            m = re.search(r"error=(.+)$", line)
            reason = (m.group(1).strip() if m else line.strip())[:140]
            failure_reasons[reason] = failure_reasons.get(reason, 0) + 1
    top_failures = sorted(failure_reasons.items(), key=lambda kv: kv[1], reverse=True)[:8]
    return {"counts": counts, "top_failures": top_failures}


def is_bridge_failure(model: str, error_msg: str) -> tuple[bool, bool]:
    """Return (is_bridge_related, safe_to_auto_restart)."""
    model_l = (model or "").lower()
    err_l = (error_msg or "").lower()
    is_bridge_model = model_l.startswith("gemini-bridge/")
    if not is_bridge_model and "gemini-bridge" not in err_l:
        return False, False
    if any(p in err_l for p in NON_AUTO_RESTART_PATTERNS):
        return True, False
    if not err_l:
        return is_bridge_model, False
    matches = any(p in err_l for p in BRIDGE_ERROR_PATTERNS)
    return (matches or is_bridge_model), matches


def scan_t3_failed_threads(lookback_hours: float) -> list[dict]:
    if not T3_DB.exists():
        return []
    cutoff_iso = (now_utc() - dt.timedelta(hours=lookback_hours)).strftime("%Y-%m-%dT%H:%M:%SZ")
    conn = sqlite3.connect(f"file:{T3_DB}?mode=ro", uri=True, timeout=5.0)
    try:
        rows = conn.execute(
            """
            SELECT t.thread_id, t.title, r.run_id, r.ordinal, r.completed_at,
                   json_extract(t.payload_json, '$.modelSelection.model') AS model,
                   json_extract(t.payload_json, '$.settledAt') AS settled_at,
                   json_extract(t.payload_json, '$.parentThreadId') AS parent_id,
                   (SELECT json_extract(i.payload_json, '$.failure.message')
                    FROM orchestration_v2_projection_turn_items i
                    WHERE i.run_id = r.run_id AND i.type = 'error'
                    ORDER BY i.ordinal DESC LIMIT 1) AS err_msg
            FROM orchestration_v2_projection_threads t
            JOIN orchestration_v2_projection_runs r ON r.thread_id = t.thread_id
              AND r.ordinal = (
                SELECT MAX(r2.ordinal) FROM orchestration_v2_projection_runs r2
                WHERE r2.thread_id = t.thread_id
              )
            WHERE r.status = 'failed'
              AND t.archived_at IS NULL AND t.deleted_at IS NULL
              AND r.completed_at >= ?
            ORDER BY r.completed_at DESC
            LIMIT 50
            """,
            (cutoff_iso,),
        ).fetchall()
    finally:
        conn.close()

    results = []
    for tid, title, run_id, ordinal, completed_at, model, settled_at, parent_id, err_msg in rows:
        is_delegated = tid.startswith("thread:delegated-task:") or bool(parent_id)
        is_settled = bool(settled_at)
        bridge_rel, safe_restart = is_bridge_failure(model or "", err_msg or "")
        if not bridge_rel:
            continue
        results.append(
            {
                "thread_id": tid,
                "title": (title or "")[:80],
                "run_id": run_id,
                "ordinal": ordinal,
                "completed_at": completed_at,
                "model": model,
                "delegated": is_delegated,
                "settled": is_settled,
                "error": (err_msg or "")[:200],
                "eligible_auto_restart": (not is_delegated) and (not is_settled) and safe_restart,
            }
        )
    return results


def send_t3_message(thread_id: str, message: str) -> tuple[bool, str]:
    if not T3_BIN.exists():
        return False, "t3 binary missing"
    try:
        r = subprocess.run(
            [str(T3_BIN), "thread", "send", thread_id, message],
            capture_output=True,
            text=True,
            timeout=20,
        )
        if r.returncode == 0:
            return True, (r.stdout or "ok").strip()[:120]
        return False, ((r.stderr or r.stdout) or f"rc={r.returncode}").strip()[:160]
    except Exception as exc:
        return False, str(exc)[:160]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--lookback-hours", type=float, default=2.0)
    ap.add_argument("--apply", action="store_true", help="Restart eligible failed threads and escalate persistent issues")
    ap.add_argument("--alert-thread", default=os.environ.get("GEMINI_TASK_ALERT_THREAD", "").strip())
    args = ap.parse_args()

    state = load_state()
    now_ts = int(now_utc().timestamp())

    services = check_services()
    health = fetch_health()
    journal = scan_journal(args.lookback_hours)
    failed_threads = scan_t3_failed_threads(args.lookback_hours)

    task_slots_ready = any(
        a.get("task_profile") and a.get("ready") and not a.get("needs_reauth")
        for a in (health.get("accounts") or [])
    )
    services_ok = all(v == "active" for v in services.values()) and health.get("ok") and task_slots_ready

    restarted: list[dict] = []
    skipped: list[dict] = []

    if args.apply and services_ok:
        for item in failed_threads:
            if not item["eligible_auto_restart"]:
                continue
            tid = item["thread_id"]
            run_key = f"{tid}::{item['run_id']}"
            if run_key in (state.get("restarted_runs") or {}):
                skipped.append({"thread_id": tid, "reason": "already_restarted_this_run"})
                continue
            recent = [t for t in (state.get("thread_restarts") or {}).get(tid, []) if t >= now_ts - 6 * 3600]
            if len(recent) >= 3:
                skipped.append({"thread_id": tid, "reason": "rate_capped_3_in_6h"})
                continue
            prompt = (
                "Авто-аудит `gemini-unified-bridge` обнаружил падение прошлого хода из-за ошибки моста "
                f"(`{item['error'][:120]}`). Мост сейчас в норме — перепроверь текущее состояние на диске/в сервисах "
                "и продолжи прерванную задачу с того места, где остановился."
            )
            ok, detail = send_t3_message(tid, prompt)
            if ok:
                state.setdefault("restarted_runs", {})[run_key] = now_ts
                state.setdefault("thread_restarts", {}).setdefault(tid, []).append(now_ts)
                restarted.append({"thread_id": tid, "title": item["title"], "run": item["ordinal"]})
            else:
                skipped.append({"thread_id": tid, "reason": f"send_failed:{detail}"})

    # Detect recurring/code-level bridge issues that need attention in the canonical bridge thread
    jc = journal.get("counts") or {}
    anomalies: list[str] = []
    if not services_ok:
        anomalies.append(f"services_or_health_degraded services={services} health_ok={health.get('ok')} task_ready={task_slots_ready}")
    if jc.get("target_detached", 0) > 0:
        anomalies.append(f"target_detached={jc['target_detached']}")
    if jc.get("reattach_exhausted", 0) > 0:
        anomalies.append(f"reattach_exhausted={jc['reattach_exhausted']}")
    if jc.get("failed_turns", 0) >= 3:
        anomalies.append(f"failed_turns={jc['failed_turns']} top={journal.get('top_failures', [])[:2]}")
    unrecovered_top = [
        f for f in failed_threads
        if not f["delegated"] and not f["settled"] and not f["eligible_auto_restart"]
    ]
    if unrecovered_top:
        anomalies.append(f"non_auto_restartable_threads={len(unrecovered_top)}")

    escalated = False
    if args.apply and anomalies and args.alert_thread:
        sig = "|".join(sorted(a.split("=")[0] for a in anomalies))
        last_ts = int(state.get("last_escalation_ts") or 0)
        last_sig = str(state.get("last_escalation_sig") or "")
        if (now_ts - last_ts) >= 7200 or sig != last_sig:
            msg = (
                "[hourly-bridge-audit] Обнаружены повторяющиеся ошибки `gemini-unified-bridge` за последние "
                f"{args.lookback_hours:g}ч:\n"
                + "\n".join(f"- {a}" for a in anomalies)
                + f"\nПерезапущено тредов: {len(restarted)}. "
                "Проверь логи `gemini-unified-bridge.service`, почини первопричину в коде, "
                "задеплой на idle и перезапусти оставшиеся упавшие треды."
            )
            ok, _ = send_t3_message(args.alert_thread, msg)
            if ok:
                state["last_escalation_ts"] = now_ts
                state["last_escalation_sig"] = sig
                escalated = True

    if args.apply:
        save_state(state)

    summary = {
        "ts": now_utc().strftime("%Y-%m-%dT%H:%M:%SZ"),
        "services_ok": services_ok,
        "services": services,
        "health_ok": health.get("ok"),
        "inflight": sum((a.get("inflight") or 0) for a in (health.get("accounts") or [])),
        "journal_counts": jc,
        "top_failures": journal.get("top_failures", [])[:4],
        "failed_bridge_threads": len(failed_threads),
        "restarted": restarted,
        "skipped": skipped,
        "anomalies": anomalies,
        "escalated": escalated,
    }
    print(json.dumps(summary, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
