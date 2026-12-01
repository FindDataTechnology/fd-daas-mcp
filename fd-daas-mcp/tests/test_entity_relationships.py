"""entity detail surfaces relationships from the gateway."""

from __future__ import annotations

import sys
from pathlib import Path

_DAAS_MCP = Path(__file__).resolve().parents[1] / "daas-mcp"
sys.path.insert(0, str(_DAAS_MCP))
import entity_tools  # noqa: E402
from registry_service import RegistryService  # noqa: E402


class _FakeSvc:
    def __init__(self, rels_cfg=None, entity=None):
        self._rels = rels_cfg or {}
        self._entity = entity

    def get_entity(self, entity_id=None, entity_type=None, code=None):
        return self._entity if self._entity is not None else {
            "code": code, "entity_type": entity_type, "name": "China"
        }

    def list_relationships(self, entity_type, code, direction="outgoing"):
        return self._rels.get(direction, [])


def test_get_entity_attaches_relationships(monkeypatch):
    svc = _FakeSvc(
        rels_cfg={
            "outgoing": [{"relation_type": "has_sector", "target": {"code": "banks"}}],
            "incoming": [{"relation_type": "tracks", "source": {"code": "GDP"}}],
        }
    )
    monkeypatch.setattr(entity_tools, "_get_service", lambda: svc)
    r = entity_tools.get_entity(entity_type="country", code="CN")
    assert "entity" in r and "error" not in r
    ent = r["entity"]
    assert ent["relationships"][0]["relation_type"] == "has_sector"
    assert ent["relationships_incoming"][0]["relation_type"] == "tracks"


def test_get_entity_by_id_has_no_relationship_lookups(monkeypatch):
    svc = _FakeSvc(entity={"id": 7, "code": "CN", "entity_type": "country"})
    monkeypatch.setattr(entity_tools, "_get_service", lambda: svc)
    r = entity_tools.get_entity(entity_id=7)
    assert "entity" in r
    assert "relationships" not in r["entity"]


def test_gateway_down_yields_empty_relationships(monkeypatch):
    svc = _FakeSvc(rels_cfg={})  # list_relationships always returns []
    monkeypatch.setattr(entity_tools, "_get_service", lambda: svc)
    r = entity_tools.get_entity(entity_type="country", code="CN")
    assert r["entity"]["relationships"] == []
    assert r["entity"]["relationships_incoming"] == []


def test_list_relationships_proxy(monkeypatch):
    seen = []

    def fake(server, tool, args):
        seen.append((tool, args))
        assert tool == "list_relationships"
        return {"result": [{"relation_type": "belongs_to"}]}

    monkeypatch.setattr(RegistryService, "_load_gateway_sync", staticmethod(lambda: fake))
    out = RegistryService(None).list_relationships("stock", "AAPL", "outgoing")
    assert out == [{"relation_type": "belongs_to"}]
    assert seen and "AAPL" in seen[0][1]
