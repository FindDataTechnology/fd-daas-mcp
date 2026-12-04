"""process_tools.extract_text chunk-failure visibility.

A map-reduce extraction that loses chunks must not look complete: the result
carries `partial: true` and the failed chunk list.
"""
from __future__ import annotations

import sys
from pathlib import Path

_DAAS_MCP = Path(__file__).resolve().parents[1] / "daas-mcp"
sys.path.insert(0, str(_DAAS_MCP))
import process_tools  # noqa: E402
sys.path.remove(str(_DAAS_MCP))


def test_extract_text_flags_partial_chunks(monkeypatch):
    monkeypatch.setattr(process_tools, "resolve_model", lambda model: {})
    monkeypatch.setattr(process_tools, "_split_chunks", lambda text, mc: ["a", "b", "c"])

    def fake_extract(model_cfg, system, chunk, schema):
        if chunk == "b":
            return None, "boom"
        if "consolidate" in system:
            return [{"merged": True}], None
        return [{"from": chunk}], None

    monkeypatch.setattr(process_tools, "extract_with_retry", fake_extract)
    out = process_tools.extract_text("long text", {}, max_chars=1)
    assert out.get("partial") is True, out
    assert out["failed_chunks"] == ["chunk 1: boom"], out
    assert "error" not in out, out


def test_extract_text_all_chunks_failed_is_error(monkeypatch):
    monkeypatch.setattr(process_tools, "resolve_model", lambda model: {})
    monkeypatch.setattr(process_tools, "_split_chunks", lambda text, mc: ["a", "b"])
    monkeypatch.setattr(
        process_tools, "extract_with_retry", lambda *a, **k: (None, "boom")
    )
    out = process_tools.extract_text("long text", {}, max_chars=1)
    assert out["error"] == "all chunks failed", out
