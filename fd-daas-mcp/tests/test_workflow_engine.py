"""Workflow engine tests (Task 4.8): manifest validation + interpolation
(unit) and manifest run over a temp DB with a stubbed dispatcher (engine
execution + end-to-end). No gateway subprocess, no LLM, no network.

``_dispatch_step`` is monkeypatched so the engine's ordering/interpolation/
on_failure/resume logic is exercised without a live fd-open-data-mcp upstream
or the sibling registry.
"""
from __future__ import annotations

import importlib.util
import os
import sys
import tempfile
from pathlib import Path

import pytest

_FD_HOME = Path(__file__).resolve().parents[1]
_WF_MCP = _FD_HOME / "workflow-mcp"
_inserted_path = str(_WF_MCP) not in sys.path
if _inserted_path:
    sys.path.insert(0, str(_WF_MCP))

# cron-mcp also ships a bare ``database`` module and workflow-mcp a
# ``workflow_tools``, so these bare names are process-global. workflow_tools
# imports ``database``/``manifest`` by bare name at exec time, so register them
# only while it loads, then restore whatever was there. This keeps this file
# importable in any collection order (e.g. after test_cron_tools.py).
def _load_module(name: str, filename: Path):
    spec = importlib.util.spec_from_file_location(name, filename)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


_BARE_NAMES = ("database", "manifest", "workflow_tools")
_saved_modules = {n: sys.modules.get(n) for n in _BARE_NAMES}
wdb = _load_module("database", _WF_MCP / "database.py")
manifest = _load_module("manifest", _WF_MCP / "manifest.py")
wt = _load_module("workflow_tools", _WF_MCP / "workflow_tools.py")
for _name, _previous in _saved_modules.items():
    if _previous is None:
        sys.modules.pop(_name, None)
    else:
        sys.modules[_name] = _previous
if _inserted_path:
    sys.path.remove(str(_WF_MCP))


@pytest.fixture(autouse=True)
def _restore_db_url():
    """_fresh_db() mutates the process-global DB URL; restore it per test so
    later modules (e.g. cron subprocess workers) don't inherit a temp path."""
    prev = os.environ.get("DAAS_DATABASE_URL")
    yield
    if prev is None:
        os.environ.pop("DAAS_DATABASE_URL", None)
    else:
        os.environ["DAAS_DATABASE_URL"] = prev


def _fresh_db() -> str:
    tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
    tmp.close()
    url = f"sqlite:///{tmp.name}"
    os.environ["DAAS_DATABASE_URL"] = url
    wdb.Database._instance = None  # re-read the new env URL
    wdb.get_database()  # create tables
    return url


# ── unit: manifest validation + interpolation ─────────────────────


def test_validate_manifest():
    valid = {"name": "demo", "steps": [{"id": "a", "server": "fd-open-data-mcp", "tool": "read"}]}
    assert manifest.validate_manifest(valid) == []
    # unknown server rejected
    assert manifest.validate_manifest(
        {"name": "x", "steps": [{"id": "a", "server": "nope", "tool": "read"}]}
    )
    # missing steps rejected
    assert manifest.validate_manifest({"name": "x"})
    # duplicate step ids rejected
    dup = {"name": "x", "steps": [
        {"id": "a", "server": "fd-open-data-mcp", "tool": "read"},
        {"id": "a", "server": "fd-open-data-mcp", "tool": "read"},
    ]}
    assert any("duplicate" in e for e in manifest.validate_manifest(dup))


def test_interpolate():
    assert manifest.interpolate_args(
        {"c": "$params.code"}, params={"code": "AAPL"}, results={}, env={}
    ) == {"c": "AAPL"}
    assert manifest.resolve_ref(
        "$steps.f.result.rows", params={}, results={"f": {"rows": [1, 2]}}, env={}
    ) == [1, 2]
    assert manifest.resolve_ref("$env.HOME", params={}, results={}, env={"HOME": "/x"}) == "/x"
    # nested dict/list walk in place
    got = manifest.interpolate({"a": ["$params.x"], "b": {"c": "$params.x"}},
                               params={"x": 1}, results={}, env={})
    assert got == {"a": [1], "b": {"c": 1}}


# ── engine execution + end-to-end (stubbed dispatcher) ────────────


def test_run_end_to_end(monkeypatch):
    _fresh_db()
    calls: list[tuple] = []

    def fake_dispatch(step, args):
        calls.append((step["id"], step["tool"], args))
        return {"result": {"echo": args}}

    monkeypatch.setattr(wt, "_dispatch_step", fake_dispatch)

    wt.register(name="demo", manifest_yaml="""
name: demo
version: 1
params:
  code: AAPL
steps:
  - id: resolve
    server: fd-open-data-mcp
    tool: resolve
    args: {code: "$params.code"}
  - id: fetch
    server: fd-open-data-mcp
    tool: fetch
    args: {concept_id: "$steps.resolve.result.echo.code"}
outputs:
  rows: "$steps.fetch.result.echo"
""")
    summary = wt.run(name="demo", params_json='{"code": "MSFT"}')
    assert summary["status"] == "completed", summary
    assert [s["status"] for s in summary["steps"]] == ["completed", "completed"]
    # params override declared default + step result interpolation
    assert calls[0][2] == {"code": "MSFT"}
    assert calls[1][2] == {"concept_id": "MSFT"}
    assert summary["outputs"] == {"rows": {"concept_id": "MSFT"}}


def test_on_failure_abort(monkeypatch):
    _fresh_db()

    def fake_dispatch(step, args):
        if step["tool"] == "boom":
            return {"error": "kapow"}
        return {"result": {"ok": True}}

    monkeypatch.setattr(wt, "_dispatch_step", fake_dispatch)
    wt.register(name="abortwf", manifest_yaml="""
name: abortwf
steps:
  - {id: s1, server: fd-open-data-mcp, tool: good}
  - {id: s2, server: fd-open-data-mcp, tool: boom}
  - {id: s3, server: fd-open-data-mcp, tool: never}
""")
    r = wt.run(name="abortwf")
    assert r["status"] == "failed"
    assert [s["status"] for s in r["steps"]] == ["completed", "failed"]
    assert r["steps"][1]["error"] == "kapow"


def test_checkpoint_pause_resume(monkeypatch):
    _fresh_db()

    def fake_dispatch(step, args):
        return {"result": {"ok": True}}

    monkeypatch.setattr(wt, "_dispatch_step", fake_dispatch)
    wt.register(name="ckpt", manifest_yaml="""
name: ckpt
steps:
  - {id: s1, server: fd-open-data-mcp, tool: t1, type: checkpoint}
  - {id: s2, server: fd-open-data-mcp, tool: t2}
""")
    r = wt.run(name="ckpt")
    assert r["status"] == "paused"
    assert "resume_token" in r

    r2 = wt.resume(run_id=r["resume_token"], approved=True)
    assert r2["status"] == "completed"
    assert [s["id"] for s in r2["steps"]] == ["s2"]


def test_continue_with_failure_is_partial_not_completed(monkeypatch):
    _fresh_db()

    def fake_dispatch(step, args):
        if step["tool"] == "boom":
            return {"error": "kapow"}
        return {"result": {"ok": True}}

    monkeypatch.setattr(wt, "_dispatch_step", fake_dispatch)
    wt.register(name="continuewf", manifest_yaml="""
name: continuewf
steps:
  - {id: s1, server: fd-open-data-mcp, tool: good}
  - {id: s2, server: fd-open-data-mcp, tool: boom, on_failure: continue}
  - {id: s3, server: fd-open-data-mcp, tool: good2}
outputs:
  ok: "$steps.s1.result.ok"
""")
    r = wt.run(name="continuewf")
    assert r["status"] == "partial", r
    assert [s["status"] for s in r["steps"]] == ["completed", "failed", "completed"]
    assert r["outputs"] == {"ok": True}  # only successful results used


def test_continue_output_referencing_failed_step_is_marked(monkeypatch):
    _fresh_db()

    def fake_dispatch(step, args):
        if step["tool"] == "boom":
            return {"error": "kapow"}
        return {"result": {"ok": True}}

    monkeypatch.setattr(wt, "_dispatch_step", fake_dispatch)
    wt.register(name="continuebadout", manifest_yaml="""
name: continuebadout
steps:
  - {id: s1, server: fd-open-data-mcp, tool: good}
  - {id: s2, server: fd-open-data-mcp, tool: boom, on_failure: continue}
outputs:
  missing: "$steps.s2.result.ok"
""")
    r = wt.run(name="continuebadout")
    assert r["status"] == "partial", r
    assert "outputs" not in r  # no silent None value
    assert "outputs_error" in r, r


def test_local_tool_returning_error_dict_is_a_failure(monkeypatch):
    _fresh_db()
    monkeypatch.setattr(
        wt, "_sibling_tools", lambda: {"daas_broken": lambda **kw: {"error": "upstream down"}}
    )
    out = wt._dispatch_step({"server": "fd-daas-mcp", "tool": "daas_broken"}, {})
    assert out == {"error": "upstream down"}, out


def test_args_referencing_failed_step_fails_that_step(monkeypatch):
    """A later step's args referencing a failed step must fail only that step
    (KeyError caught) instead of escaping run() and leaving the run 'running'."""
    _fresh_db()

    def fake_dispatch(step, args):
        if step["tool"] == "boom":
            return {"error": "kapow"}
        return {"result": {"ok": True}}

    monkeypatch.setattr(wt, "_dispatch_step", fake_dispatch)
    wt.register(name="badref", manifest_yaml="""
name: badref
steps:
  - {id: s1, server: fd-open-data-mcp, tool: boom, on_failure: continue}
  - {id: s2, server: fd-open-data-mcp, tool: good, on_failure: continue, args: {x: "$steps.s1.result.ok"}}
  - {id: s3, server: fd-open-data-mcp, tool: good2}
outputs: {v: "$steps.s3.result.ok"}
""")
    r = wt.run(name="badref")
    assert r["status"] == "partial", r
    assert [s["status"] for s in r["steps"]] == ["failed", "failed", "completed"]
    assert "KeyError" in r["steps"][1]["error"]


def test_dispatch_exception_is_a_step_failure(monkeypatch):
    _fresh_db()

    def fake_dispatch(step, args):
        raise RuntimeError("kaboom")

    monkeypatch.setattr(wt, "_dispatch_step", fake_dispatch)
    wt.register(name="dispatchboom", manifest_yaml="""
name: dispatchboom
steps:
  - {id: s1, server: fd-open-data-mcp, tool: any}
""")
    r = wt.run(name="dispatchboom")
    assert r["status"] == "failed", r
    assert r["steps"][0]["status"] == "failed"
    assert "kaboom" in r["steps"][0]["error"]
