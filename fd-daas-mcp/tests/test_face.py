"""Consumer-face selection: registration decides, not call time."""

from __future__ import annotations

import pytest

from daas.fd_daas_mcp import face


def test_default_is_full(monkeypatch):
    monkeypatch.delenv(face.FACE_ENV, raising=False)
    assert face.active_face() == "full"
    assert face.consumer_tool_names() is None


def test_consumer_keeps_only_commercial(monkeypatch):
    monkeypatch.setenv(face.FACE_ENV, "consumer")
    names = face.consumer_tool_names()
    assert names is not None
    # Read-only catalog queries survive.
    assert {"daas_list_sources", "daas_search_functions", "alerts_get_series_latest"} <= names
    # Management and execution actions do not.
    for gone in ("daas_fetch_data", "daas_create_datasource", "cron_list_schedules"):
        assert gone not in names


def test_consumer_set_is_the_manifest_commercial_set(monkeypatch):
    monkeypatch.setenv(face.FACE_ENV, "consumer")
    from daas.fd_daas_mcp.selfcheck import commercial_tool_set

    assert face.consumer_tool_names() == commercial_tool_set()


def test_unknown_face_fails_fast(monkeypatch):
    monkeypatch.setenv(face.FACE_ENV, "bogus")
    with pytest.raises(ValueError):
        face.active_face()
