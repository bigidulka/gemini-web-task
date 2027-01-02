"""Regression test for P0 safety boundary exclusions in deploy/t3-bridge-audit.py."""

from __future__ import annotations

import importlib.util
import json
import sqlite3
from pathlib import Path

AUDIT_SCRIPT = Path(__file__).resolve().parents[1] / "deploy" / "t3-bridge-audit.py"


def _load_audit_module():
    spec = importlib.util.spec_from_file_location("t3_bridge_audit", AUDIT_SCRIPT)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_scan_t3_failed_threads_excludes_protected_projects_and_threads(tmp_path, monkeypatch):
    mod = _load_audit_module()
    db_path = tmp_path / "statev2.sqlite"
    conn = sqlite3.connect(db_path)
    conn.executescript(
        """
        CREATE TABLE projection_projects (
            project_id TEXT PRIMARY KEY,
            title TEXT
        );
        CREATE TABLE orchestration_v2_projection_threads (
            thread_id TEXT PRIMARY KEY,
            project_id TEXT,
            title TEXT,
            payload_json TEXT,
            archived_at TEXT,
            deleted_at TEXT
        );
        CREATE TABLE orchestration_v2_projection_runs (
            run_id TEXT PRIMARY KEY,
            thread_id TEXT,
            ordinal INTEGER,
            status TEXT,
            completed_at TEXT
        );
        CREATE TABLE orchestration_v2_projection_turn_items (
            run_id TEXT,
            type TEXT,
            payload_json TEXT
        );
        """
    )

    projects = [
        ("mcp:8270a11a-a997-4cfd-9161-4c19caf16dab", "BI.ZONE / Standoff"),
        ("ed71f80e-33fe-4e69-b022-926c79632295", "surebet"),
        ("mcp:8fdd039f-1c71-40c3-a2a2-fc26ef7b8aac", "Payments & Treasury"),
        ("mcp:c135e0c0-f6a1-4509-aaf8-6305aa2d4baf", "dex-bot"),
        ("mcp:8d6207dc-ff72-469d-8372-505daa4c1d65", "HFT Lab"),
        ("mcp:ee712605-440c-47f7-9df4-dd40d62c41f8", "supply-router"),
        ("proj-safe", "Research Lab"),
        ("proj-nzt", "NZT Personal"),
    ]
    conn.executemany("INSERT INTO projection_projects VALUES (?, ?)", projects)

    payload = json.dumps({"modelSelection": {"model": "gemini-bridge/gemini-task-neon"}})
    threads = [
        # Excluded by project_id (including arbitrary titles like ARTEX & Strix / Pentest-Skill & Hygiene)
        ("t-artex", "mcp:8270a11a-a997-4cfd-9161-4c19caf16dab", "ARTEX & Strix · Стенд"),
        ("t-pentest", "mcp:8270a11a-a997-4cfd-9161-4c19caf16dab", "Pentest-Skill & Hygiene"),
        ("t-surebet", "ed71f80e-33fe-4e69-b022-926c79632295", "★ Оркестратор · surebet"),
        ("t-payments", "mcp:8fdd039f-1c71-40c3-a2a2-fc26ef7b8aac", "★ Оркестратор · Payments & Treasury"),
        ("t-dexbot", "mcp:c135e0c0-f6a1-4509-aaf8-6305aa2d4baf", "dex-bot · @txvodex_bot"),
        ("t-hft", "mcp:8d6207dc-ff72-469d-8372-505daa4c1d65", "★ Оркестратор · HFT Lab"),
        ("t-supply", "mcp:ee712605-440c-47f7-9df4-dd40d62c41f8", "FunPay · supply-router (freeze)"),
        # Excluded by explicit thread_id even with unrelated title/project
        ("mcp:c5ac2ec2-f2d6-4ad2-af60-d044347a41b3", "proj-safe", "Renamed RO thread"),
        ("mcp:launch:53f10f594d8a923412ebcad0b6e3b0a72560de31cec08043a157b38d57c231d5", "proj-safe", "Renamed personal"),
        ("4cf8a38a-47d6-41d6-91b7-821c4cca804e", "proj-safe", "Renamed dispute"),
        # Excluded by title / project_title patterns (case-insensitive, including Cyrillic)
        ("t-fin-title", "proj-safe", "Личные финансы и карты"),
        ("t-bybit-title", "proj-safe", "Neon и возврат трат Bybit"),
        ("t-funpay-title", "proj-safe", "Перепродажа на funpay"),
        ("t-bizone-title", "proj-safe", "Контекст bi.zone расследования"),
        ("t-nzt-title", "proj-safe", "nzt стратегия"),
        ("t-nzt-proj", "proj-nzt", "Обычный тред"),
        ("t-hyper-title", "proj-safe", "Dot · гипервизор"),
        # Eligible thread that MUST remain included
        ("t-eligible", "proj-safe", "Algo-Radar · Скринер и сигналы"),
    ]
    for idx, (tid, pid, title) in enumerate(threads, start=1):
        conn.execute(
            "INSERT INTO orchestration_v2_projection_threads VALUES (?, ?, ?, ?, NULL, NULL)",
            (tid, pid, title, payload),
        )
        conn.execute(
            "INSERT INTO orchestration_v2_projection_runs VALUES (?, ?, 1, 'failed', ?)",
            (f"run-{idx}", tid, f"2027-01-02T10:00:{idx:02d}Z"),
        )
    # Subagent with real statev2.sqlite lineage shape (and non-delegated-task thread_id) MUST be excluded
    subagent_payload = json.dumps(
        {
            "modelSelection": {"model": "gemini-bridge/gemini-task-neon"},
            "lineage": {"parentThreadId": "t-eligible", "relationshipToParent": "subagent"},
        }
    )
    conn.execute(
        "INSERT INTO orchestration_v2_projection_threads VALUES (?, ?, ?, ?, NULL, NULL)",
        ("thread:subagent:5ce06321b86c6a65", "proj-safe", "Subagent worker", subagent_payload),
    )
    conn.execute(
        "INSERT INTO orchestration_v2_projection_runs VALUES (?, ?, 1, 'failed', ?)",
        ("run-subagent", "thread:subagent:5ce06321b86c6a65", "2027-01-02T10:01:00Z"),
    )
    conn.commit()
    conn.close()

    monkeypatch.setattr(mod, "T3_DB", db_path)
    result = mod.scan_t3_failed_threads()
    assert [row["thread_id"] for row in result] == ["t-eligible"]
    assert mod.scan_t3_failed_threads("t-artex") == []
    assert mod.scan_t3_failed_threads("t-bybit-title") == []
    assert mod.scan_t3_failed_threads("thread:subagent:5ce06321b86c6a65") == []
    assert [row["thread_id"] for row in mod.scan_t3_failed_threads("t-eligible")] == ["t-eligible"]
