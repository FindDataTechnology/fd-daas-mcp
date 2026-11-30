"""entity discovery: type-less search proxies the gateway's semantic search."""

from __future__ import annotations

import json
import sys
from pathlib import Path

_DAAS_MCP = Path(__file__).resolve().parents[1] / "daas-mcp"
sys.path.insert(0, str(_DAAS_MCP))
from registry_service import RegistryService  # noqa: E402


def _service_with(monkeypatch, fake):
    monkeypatch.setattr(
        RegistryService, "_load_gateway_sync", staticmethod(lambda: fake)
    )
    # search_entities does not touch the session on either path.
    return RegistryService(None)


def test_typeless_query_uses_semantic_search(monkeypatch):
    calls = []

    def fake(server, tool, args):
        calls.append((server, tool, json.loads(args)))
        assert tool == "semantic_search_entities"
        return {"result": {"count": 1, "results": [
            {"id": 42, "entity_type": "stock", "code": "002594",
             "name_en": "BYD", "name_zh": "比亚迪",
             "metadata": {"ticker": "002594", "exchange": "SZSE"}},
        ]}}

    svc = _service_with(monkeypatch, fake)
    hits = svc.search_entities("比亚迪")
    assert calls and calls[0][1] == "semantic_search_entities"
    assert len(hits) == 1
    assert hits[0]["code"] == "002594"
    assert hits[0]["name_zh"] == "比亚迪"
    assert hits[0]["ticker"] == "002594"


def test_typed_query_keeps_list_entities_path(monkeypatch):
    calls = []

    def fake(server, tool, args):
        calls.append(tool)
        assert tool == "list_entities"
        return {"result": [
            {"id": 1, "entity_type": "stock", "code": "002594",
             "name_en": "BYD", "name_zh": "比亚迪", "metadata": {}},
            {"id": 2, "entity_type": "stock", "code": "600519",
             "name_en": "Kweichow Moutai", "name_zh": "贵州茅台", "metadata": {}},
        ]}

    svc = _service_with(monkeypatch, fake)
    hits = svc.search_entities("比亚迪", entity_type="stock")
    assert calls == ["list_entities"]
    assert [h["code"] for h in hits] == ["002594"]


def test_gateway_unavailable_degrades_to_empty(monkeypatch):
    svc = _service_with(monkeypatch, None)
    assert svc.search_entities("anything") == []
