"""Investment-research solution-ops read model tests."""
from __future__ import annotations

from datetime import datetime, timezone

from daas.fd_daas_mcp import solution_ops as so


NOW = datetime(2026, 12, 27, 12, 0, tzinfo=timezone.utc)


def _stats(**over):
    base = {
        "daas_functions": 57,
        "datasources": 22,
        "executions": 14,
        "exec_completed": 13,
        "exec_failed": 1,
        "exec_7d": 2,
        "last_exec_at": datetime(2026, 12, 27, 9, 0, tzinfo=timezone.utc),
        "observations": 307666,
        "observation_max_date": "2026-12-22",
        "schedules": 2,
        "schedules_enabled": 2,
        "schedules_overdue": 0,
        "last_schedule_run_at": datetime(2026, 12, 27, 8, 0, tzinfo=timezone.utc),
        "upstreams": 1,
        "upstreams_enabled": 1,
        "scraw_tables": 66,
        "scraw_max_date": "2026-12-22",
    }
    base.update(over)
    return base


def test_build_ops_is_honest_about_stale_executions_and_schedules():
    stale = _stats(
        datasources=0,
        executions=44218,
        exec_completed=44204,
        exec_failed=14,
        exec_7d=0,
        last_exec_at=datetime(2026, 11, 19, 10, 36, 0, tzinfo=timezone.utc),
        schedules=11,
        schedules_enabled=11,
        schedules_overdue=11,
        last_schedule_run_at=datetime(2026, 11, 19, 10, 36, 0, tzinfo=timezone.utc),
        observations=0,
        scraw_tables=0,
    )
    out = so.build_ops(stale, 120, now=NOW)
    assert out["schema"] == "solution-ops/v1"
    assert out["domain"] == "investment-research"
    assert out["evaluation"]["status"] == "fail"
    assert out["monitoring"]["status"] == "fail"
    checks = {c["id"]: c for c in out["evaluation"]["checks"]}
    assert checks["execution_freshness"]["status"] == "fail"
    assert checks["schedule_health"]["status"] == "fail"
    assert checks["research_data_freshness"]["status"] == "pass"
    assert checks["observation_coverage"]["status"] == "fail"
    assert checks["datasource_registry"]["status"] == "warn"
    sig = {s["id"]: s for s in out["monitoring"]["signals"]}
    assert sig["data:execution_freshness"]["ok"] is False
    assert sig["data:schedule_health"]["ok"] is False
    assert sig["data:observation_coverage"]["ok"] is False
    metrics = {m["id"]: m for m in out["metrics"]}
    assert metrics["daas_executions_7d"]["value"] == 0
    assert metrics["daas_schedules_overdue"]["value"] == 11


def test_build_ops_evaluation_passes_when_all_fresh_and_schedules_clear():
    out = so.build_ops(_stats(), 40, now=NOW)
    assert out["evaluation"]["status"] == "pass"
    assert out["monitoring"]["status"] == "pass"
    checks = {c["id"]: c for c in out["evaluation"]["checks"]}
    assert checks["datasource_registry"]["status"] == "pass"
    assert checks["observation_coverage"]["status"] == "pass"
    assert checks["schedule_health"]["status"] == "pass"


def test_build_ops_never_leaks_connection_material():
    out = so.build_ops(_stats(), 10, now=NOW)
    import json

    blob = json.dumps(out)
    assert "postgres://" not in blob and "postgresql://" not in blob
    assert "password" not in blob.lower()


def test_ops_endpoint_503_without_dsn(monkeypatch):
    monkeypatch.delenv("FD_DAAS_MCP_PG_URI", raising=False)
    resp = so.ops_endpoint(None)
    assert resp.status_code == 503
    assert b"solution-ops unavailable" in resp.body
