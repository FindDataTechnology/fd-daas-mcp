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
    # Reachable is not functional: a failed tool smoke fails the verdict.
    assert selfcheck._health_verdict(
        [{"reachable": True, "functional": False}, {"reachable": True, "functional": False}]
    ) == ("FAILED", "all_dysfunctional")
    # At least one working upstream is not a total failure.
    assert selfcheck._health_verdict(
        [{"reachable": True, "functional": False}, {"reachable": True, "functional": True}]
    ) == ("OK", "ok")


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


def _fake_gateway_tools(monkeypatch, *, health, list_tools):
    import sys
    import types

    fake = types.ModuleType("gateway_tools")
    fake.gateway_health_sync = health
    fake.list_data_mcp_tools_sync = list_tools
    monkeypatch.setitem(sys.modules, "gateway_tools", fake)
    return fake


def test_gateway_health_line_smokes_tools(monkeypatch):
    from daas.fd_daas_mcp import selfcheck

    ups = [{"name": "u1", "reachable": True, "action": "healthy", "transport_after": "http"}]
    _fake_gateway_tools(monkeypatch, health=lambda: {"upstreams": list(ups)},
                        list_tools=lambda name: {"error": "tools broken"})
    out = selfcheck._gateway_health_line()
    assert out["state"] == "all_dysfunctional", out
    assert "tool-smoke-failed" in out["line"]

    _fake_gateway_tools(monkeypatch, health=lambda: {"upstreams": list(ups)},
                        list_tools=lambda name: {"tools": [{"name": "t"}]})
    out = selfcheck._gateway_health_line()
    assert out["state"] == "ok", out


def test_gateway_health_line_skip_on_probe_error(monkeypatch):
    from daas.fd_daas_mcp import selfcheck

    def _boom():
        raise RuntimeError("probe died")

    _fake_gateway_tools(monkeypatch, health=_boom, list_tools=lambda name: {"tools": []})
    assert selfcheck._gateway_health_line()["state"] == "skip"


def test_main_fails_when_probe_is_skip(monkeypatch, capsys):
    from daas.fd_daas_mcp import selfcheck

    monkeypatch.setattr(selfcheck, "run_invariants", _stub_invariants_ok)
    monkeypatch.setattr(
        selfcheck, "_gateway_health_line",
        lambda: {"line": "[SKIP] gateway-health: probe unavailable", "state": "skip"},
    )
    assert selfcheck.main([]) != 0
    assert "PASSED" not in capsys.readouterr().out


def test_main_fails_on_all_dysfunctional_even_allow_degraded(monkeypatch, capsys):
    from daas.fd_daas_mcp import selfcheck

    monkeypatch.setattr(selfcheck, "run_invariants", _stub_invariants_ok)
    monkeypatch.setattr(
        selfcheck, "_gateway_health_line",
        lambda: {"line": "[FAILED] gateway-health: tools failing", "state": "all_dysfunctional"},
    )
    assert selfcheck.main(["--allow-degraded"]) != 0
    assert "PASSED" not in capsys.readouterr().out
