import io
import json
import sys
import types
from contextlib import nullcontext
from pathlib import Path
from unittest import mock

import pytest

MCP_DIR = Path(__file__).resolve().parent.parent
if str(MCP_DIR) not in sys.path:
    sys.path.insert(0, str(MCP_DIR))

if "proteus" not in sys.modules:
    proteus_mod = types.ModuleType("proteus")
    proteus_mod.store = types.SimpleNamespace()
    proteus_cli = types.ModuleType("proteus.cli")
    proteus_cli.live_browser = lambda _meta: None
    sys.modules["proteus"] = proteus_mod
    sys.modules["proteus.cli"] = proteus_cli

import proteus_task  # noqa: E402


ROUTE = {
    "account": "acct-hash",
    "profile": "prof-1",
    "proxy": "proxy-1",
    "pid": 1234,
    "started": "2026-12-31T00:00:00Z",
}

META = {"id": "prof-1", "network": {"proxy_id": "proxy-1"}}
RUNNING = {"prof-1": {"headless": True, "pid": 1234, "started_at": "2026-12-31T00:00:00Z"}}


def _patch_runtime(monkeypatch, eval_result):
    monkeypatch.setattr(proteus_task.store, "find", lambda _p: META, raising=False)
    monkeypatch.setattr(proteus_task.store, "running", lambda: RUNNING, raising=False)
    monkeypatch.setattr(proteus_task, "live_browser", lambda _m: types.SimpleNamespace(close=lambda: None))
    monkeypatch.setattr(proteus_task, "acquire_shared_page", lambda *_a, **_kw: object())
    monkeypatch.setattr(proteus_task, "eval_with_retry", lambda *_a, **_kw: eval_result)


def test_exit_codes_are_distinct_and_preflight_is_44():
    assert proteus_task.WorkerError.code == 1
    assert proteus_task.AuthError.code == 42
    assert proteus_task.CatalogError.code == 43
    assert proteus_task.PreflightNetworkError.code == 44
    assert proteus_task.RouteError.code == 45


def test_quota_network_error_raises_preflight_network_error(monkeypatch):
    _patch_runtime(monkeypatch, {"err": "network:Failed to fetch"})
    with pytest.raises(proteus_task.PreflightNetworkError) as exc_info:
        proteus_task.run_request({"operation": "quota", "route": ROUTE, "body": {}})
    assert exc_info.value.code == 44


def test_quota_non_network_error_stays_worker_error(monkeypatch):
    _patch_runtime(monkeypatch, {"err": "http:502"})
    with pytest.raises(proteus_task.WorkerError) as exc_info:
        proteus_task.run_request({"operation": "quota", "route": ROUTE, "body": {}})
    assert not isinstance(exc_info.value, proteus_task.PreflightNetworkError)
    assert exc_info.value.code == 1


def test_catalog_network_error_raises_preflight_network_error(monkeypatch):
    _patch_runtime(monkeypatch, {"err": "network:Failed to fetch"})
    with pytest.raises(proteus_task.PreflightNetworkError) as exc_info:
        proteus_task.run_request({"operation": "catalog", "route": ROUTE})
    assert exc_info.value.code == 44


def test_catalog_non_network_error_stays_catalog_error(monkeypatch):
    _patch_runtime(monkeypatch, {"err": "catalog"})
    with pytest.raises(proteus_task.CatalogError) as exc_info:
        proteus_task.run_request({"operation": "catalog", "route": ROUTE})
    assert exc_info.value.code == 43


def test_main_retries_quota_preflight_network_error_with_short_backoff(monkeypatch):
    sleeps = []
    calls = []

    def fake_run_request(_req):
        calls.append(1)
        raise proteus_task.PreflightNetworkError("Quota fetch failed (network:Failed to fetch)")

    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps({"operation": "quota", "route": ROUTE})))
    monkeypatch.setattr(proteus_task, "run_request", fake_run_request)
    monkeypatch.setattr(proteus_task.time, "sleep", sleeps.append)

    with pytest.raises(proteus_task.PreflightNetworkError) as exc_info:
        proteus_task.main()
    assert exc_info.value.code == 44
    assert sleeps == [2, 5]
    assert len(calls) == 3


def test_recent_stream_outage_delays_only_new_turns(monkeypatch):
    _patch_runtime(monkeypatch, {})
    sleeps = []
    monkeypatch.setattr(proteus_task.time, "sleep", sleeps.append)
    monkeypatch.setattr(proteus_task.time, "time", lambda: 110)
    monkeypatch.setattr(proteus_task, "live_browser", mock.Mock(side_effect=ConnectionError))
    with mock.patch.object(Path, "stat", return_value=types.SimpleNamespace(st_mtime=100)):
        for fields in ({"resumeToken": "resume"}, {"request": {}}):
            with pytest.raises(ConnectionError):
                proteus_task.run_request({"operation": "executeSubscription", "route": ROUTE,
                                          "body": {"variables": {"input": fields}}})
            assert len(sleeps) == int("request" in fields)
    assert 20 <= sleeps[0] <= 24
