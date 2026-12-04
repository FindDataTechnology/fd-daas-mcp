"""Selfcheck invariants runnable as a pytest assertion (no drift from __main__)."""
from __future__ import annotations

from daas.fd_daas_mcp import selfcheck


def test_run_invariants_returns_ok():
    result = selfcheck.run_invariants()
    assert result["ok"] is True, (
        f"selfcheck invariants failed: "
        + "; ".join(f"{c['name']}={c['detail']}" for c in result["checks"] if not c["ok"])
    )


def test_run_invariants_has_nine_checks():
    result = selfcheck.run_invariants()
    names = [c["name"] for c in result["checks"]]
    assert names == [
        "tool-count",
        "collisions",
        "leaf-isolation",
        "no-scheduler-thread",
        "report-no-core-failure",
        "pdf-optional-state",
        "default-db-not-in-package",
        "tool-surface-coverage",
        "tool-surface-no-ghosts",
    ]


def test_run_invariants_tool_count_meets_baseline():
    result = selfcheck.run_invariants()
    assert result["tool_count"] >= 155
    assert len(result["group_counts"]) >= 6


def test_health_verdict_classifies_reachability():
    from daas.fd_daas_mcp import selfcheck

    assert selfcheck._health_verdict([]) == ("OK", "unknown")
    assert selfcheck._health_verdict([{"reachable": None}]) == ("OK", "unknown")
    assert selfcheck._health_verdict([{"reachable": True}]) == ("OK", "ok")
    assert selfcheck._health_verdict(
        [{"reachable": True}, {"reachable": False}]
    ) == ("DEGRADED", "partial")
    assert selfcheck._health_verdict(
        [{"reachable": False}, {"reachable": False}, {"reachable": None}]
    ) == ("DEGRADED", "all_down")


def _stub_invariants_ok():
    return {"ok": True, "checks": [], "tool_count": 0, "group_counts": {}}


def test_main_fails_when_all_gateway_upstreams_down(monkeypatch, capsys):
    from daas.fd_daas_mcp import selfcheck

    monkeypatch.setattr(selfcheck, "run_invariants", _stub_invariants_ok)
    monkeypatch.setattr(
        selfcheck,
        "_gateway_health_line",
        lambda: {"line": "[DEGRADED] gateway-health: all unreachable", "state": "all_down"},
    )
    rc = selfcheck.main([])
    out = capsys.readouterr().out
    assert rc != 0
    assert "PASSED" not in out
    assert "gateway" in out.lower()


def test_main_passes_on_partial_degraded(monkeypatch, capsys):
    from daas.fd_daas_mcp import selfcheck

    monkeypatch.setattr(selfcheck, "run_invariants", _stub_invariants_ok)
    monkeypatch.setattr(
        selfcheck,
        "_gateway_health_line",
        lambda: {"line": "[DEGRADED] gateway-health: one down", "state": "partial"},
    )
    assert selfcheck.main([]) == 0
    assert "PASSED" in capsys.readouterr().out


def test_main_passes_when_gateway_ok(monkeypatch, capsys):
    from daas.fd_daas_mcp import selfcheck

    monkeypatch.setattr(selfcheck, "run_invariants", _stub_invariants_ok)
    monkeypatch.setattr(
        selfcheck,
        "_gateway_health_line",
        lambda: {"line": "[OK] gateway-health", "state": "ok"},
    )
    assert selfcheck.main([]) == 0
    assert "PASSED" in capsys.readouterr().out


def test_main_allow_degraded_overrides_all_down(monkeypatch, capsys):
    from daas.fd_daas_mcp import selfcheck

    monkeypatch.setattr(selfcheck, "run_invariants", _stub_invariants_ok)
    monkeypatch.setattr(
        selfcheck,
        "_gateway_health_line",
        lambda: {"line": "[DEGRADED] gateway-health: all unreachable", "state": "all_down"},
    )
    assert selfcheck.main(["--allow-degraded"]) == 0
    assert "PASSED" in capsys.readouterr().out
