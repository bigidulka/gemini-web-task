#!/usr/bin/env python3
"""Resume open T3 chats whose latest run failed, and audit Gemini separately."""

from __future__ import annotations

import argparse
import datetime as dt
import fcntl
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

# Safety boundary: never auto-resume BI.ZONE/Standoff, financial/trading, NZT, or RO Hypervisor chats.
EXCLUDED_PROJECT_IDS = frozenset({
    "mcp:8270a11a-a997-4cfd-9161-4c19caf16dab",  # BI.ZONE / Standoff
    "ed71f80e-33fe-4e69-b022-926c79632295",      # surebet
    "mcp:8fdd039f-1c71-40c3-a2a2-fc26ef7b8aac",  # Payments & Treasury
    "mcp:c135e0c0-f6a1-4509-aaf8-6305aa2d4baf",  # dex-bot
    "mcp:8d6207dc-ff72-469d-8372-505daa4c1d65",  # HFT Lab
    "mcp:ee712605-440c-47f7-9df4-dd40d62c41f8",  # supply-router
})
EXCLUDED_THREAD_IDS = frozenset({
    "mcp:c5ac2ec2-f2d6-4ad2-af60-d044347a41b3",                                  # Гипервизор (RO)
    "mcp:launch:53f10f594d8a923412ebcad0b6e3b0a72560de31cec08043a157b38d57c231d5",  # Финансы · Личный финансовый агент
    "4cf8a38a-47d6-41d6-91b7-821c4cca804e",                                      # Финансы · Диспуты Bybit / Anthropic (Neon)
    "mcp:launch:18d7eb52846982423201998a036b0565d6bf2668865791ce606c4d5b980cb894",  # Payments & Treasury
    "mcp:launch:c36a65c9a68f7e03f90c5fd36190c3cfafbfa2a1050b07d8b2028a1c9679418e",  # surebet
    "c227f3a4-4cfc-4847-82e2-8b342127776b",                                      # dex-bot
    "mcp:launch:78958a693e9a747bd16c1fb92b167cfdf6359d32beb28989d929fc696594e05b",  # HFT Lab
    "mcp:41f14a47-e99b-4323-b0d6-7e3f92b06edb",                                  # FunPay supply-router
    "mcp:launch:dae49e0052e2b3fd5cbbf6cbd1e8583a6e4daaf6de61b65b6ba0e8c4182cef2e",  # BI.ZONE
    "mcp:launch:1a0b03f61b5adf9f9d8ff60f873b4c876b628a1e66b0cfa476aff0437383fd99",  # ARTEX & Strix
    "mcp:launch:b26c1647b56d5fc448e12d98481361bf9cb4d7db767acb832a393ff572dc0736",  # Pentest-Skill
    "mcp:launch:16a3abff240b5deceabaf8f42bae2a28002fe50d887b13414a72e573efdd3185",  # NZT
    "mcp:launch:f137e4062591025ce8ee1757d90f57c935b44ba4671798cd6b8d829b3142056d",  # pred-edge-radar
})
EXCLUDED_TITLE_SUBSTRINGS = (
    "nzt",
    "гипервизор",
    "bi.zone",
    "standoff",
    "финанс",
    "bybit",
    "funpay",
    "payments & treasury",
    "dex-bot",
    "surebet",
    "hft lab",
    "supply-router",
)


def _is_excluded_thread(
    thread_id: str,
    title: str | None,
    project_id: str | None,
    project_title: str | None,
) -> bool:
    if thread_id in EXCLUDED_THREAD_IDS:
        return True
    if project_id and project_id in EXCLUDED_PROJECT_IDS:
        return True
    blob = f"{title or ''}\n{project_title or ''}".casefold()
    return any(pattern in blob for pattern in EXCLUDED_TITLE_SUBSTRINGS)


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


def scan_t3_failed_threads(thread_id: str | None = None) -> list[dict]:
    conn = sqlite3.connect(f"file:{T3_DB}?mode=ro", uri=True, timeout=5.0)
    conn.row_factory = sqlite3.Row
    try:
        rows = conn.execute(
            """
            SELECT t.thread_id, t.title, t.project_id, p.title AS project_title,
                   r.run_id, r.ordinal,
                   json_extract(t.payload_json, '$.modelSelection.model') AS model,
                   EXISTS (
                       SELECT 1 FROM orchestration_v2_projection_turn_items i
                       WHERE i.run_id = r.run_id AND i.type = 'error'
                         AND json_extract(i.payload_json, '$.failure.message') LIKE '%outcome unknown%'
                   ) AS uncertain,
                   EXISTS (
                       SELECT 1 FROM orchestration_v2_projection_turn_items i
                       WHERE i.run_id = r.run_id AND i.type = 'error'
                         AND json_extract(i.payload_json, '$.failure.message') LIKE '%blind replay of the same prompt is blocked%'
                   ) AS replay_blocked
            FROM orchestration_v2_projection_threads t
            JOIN orchestration_v2_projection_runs r ON r.thread_id = t.thread_id
              AND r.ordinal = (
                SELECT MAX(r2.ordinal) FROM orchestration_v2_projection_runs r2
                WHERE r2.thread_id = t.thread_id
              )
            LEFT JOIN projection_projects p ON p.project_id = t.project_id
            WHERE r.status = 'failed'
              AND t.archived_at IS NULL AND t.deleted_at IS NULL
              AND json_extract(t.payload_json, '$.settledAt') IS NULL
              AND json_extract(t.payload_json, '$.lineage.parentThreadId') IS NULL
              AND COALESCE(json_extract(t.payload_json, '$.lineage.relationshipToParent'), '') != 'subagent'
              AND t.thread_id NOT LIKE 'thread:delegated-task:%'
              AND (? IS NULL OR t.thread_id = ?)
            ORDER BY r.completed_at
            """,
            (thread_id, thread_id),
        )
        out: list[dict] = []
        for row in rows:
            item = dict(row)
            if _is_excluded_thread(
                item["thread_id"],
                item.get("title"),
                item.get("project_id"),
                item.get("project_title"),
            ):
                continue
            item.pop("project_id", None)
            item.pop("project_title", None)
            out.append(item)
        return out
    finally:
        conn.close()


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
    ap.add_argument("--chats-only", action="store_true")
    args = ap.parse_args()

    if args.apply:
        STATE_DIR.mkdir(parents=True, exist_ok=True)
        lock = (STATE_DIR / "t3-audit.lock").open("a")
        fcntl.flock(lock, fcntl.LOCK_EX)

    state = load_state()
    now_ts = int(now_utc().timestamp())

    services = {} if args.chats_only else check_services()
    health = fetch_health()
    journal = {} if args.chats_only else scan_journal(args.lookback_hours)
    failed_threads = scan_t3_failed_threads()

    task_slots_ready = any(
        a.get("task_profile") and a.get("ready") and not a.get("needs_reauth")
        and not (a.get("cooldown_secs") or 0)
        for a in (health.get("accounts") or [])
    )
    services_ok = all(v == "active" for v in services.values()) and health.get("ok") and task_slots_ready

    restarted: list[dict] = []
    skipped: list[dict] = []

    if args.apply:
        for item in failed_threads:
            tid = item["thread_id"]
            run_key = f"{tid}::{item['run_id']}"
            if run_key in (state.get("restarted_runs") or {}):
                skipped.append({"thread_id": tid, "reason": "already_restarted_this_run"})
                continue
            recent = [t for t in (state.get("thread_restarts") or {}).get(tid, []) if t >= now_ts - 6 * 3600]
            if len(recent) >= 3:
                skipped.append({"thread_id": tid, "reason": "rate_capped_3_in_6h"})
                continue
            if recent and now_ts - max(recent) < 120:
                skipped.append({"thread_id": tid, "reason": "retry_backoff"})
                continue
            if (item["model"] or "").startswith("gemini-bridge/gemini-task") and (
                not services_ok or restarted
            ):
                skipped.append({"thread_id": tid, "reason": "wait_for_bridge_slot"})
                continue
            if scan_t3_failed_threads(tid) != [item]:
                continue
            prompt = (
                "Прошлый ход завершился со статусом failed. Проверь, что уже сделано, "
                "и продолжи с места остановки в рамках исходного поручения. "
                "Не повторяй выполненные действия или операции с неизвестным результатом. "
                "Если задача закрыта или отменена, ничего не запускай."
            )
            if item["uncertain"]:
                prompt = (
                    "После обрыва результат предыдущего хода неизвестен. Сначала только чтением "
                    "сверь историю, фактическое состояние и незавершённые операции. "
                    "Не повторяй прошлый запрос. Продолжай только с подтверждённого места, "
                    "если предыдущая работа остановлена и следующий шаг точно не выполнен. "
                    "Иначе сообщи, что удалось установить, без новых действий."
                )
                if item["replay_blocked"]:
                    prompt = (
                        f"После сбоя хода №{item['ordinal']} проверь только чтением историю и "
                        "фактические результаты исходной задачи. Не повторяй запросы или действия. "
                        "Сообщи, что завершено и что осталось неподтверждённым."
                    )
            ok, detail = send_t3_message(tid, prompt)
            if ok:
                state.setdefault("restarted_runs", {})[run_key] = now_ts
                state.setdefault("thread_restarts", {}).setdefault(tid, []).append(now_ts)
                save_state(state)
                restarted.append({"thread_id": tid, "title": item["title"], "run": item["ordinal"]})
            else:
                skipped.append({"thread_id": tid, "reason": f"send_failed:{detail}"})

    if args.chats_only:
        print(json.dumps({"failed": len(failed_threads), "sent": len(restarted),
                          "skipped": [i["reason"].split(":")[0] for i in skipped]}))
        return 0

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
        "failed_open_chats": len(failed_threads),
        "restarted": restarted,
        "skipped": skipped,
        "anomalies": anomalies,
        "escalated": escalated,
    }
    print(json.dumps(summary, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
