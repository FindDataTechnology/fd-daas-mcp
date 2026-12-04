"""Tests for the DAAS catalog export (supply-catalog data-anchor feed).

Contract under test (paas change add-supply-catalog-unification task 2.1):
- export count equals the catalog tables' enabled-row counts (reconciliation
  the facet puller's G1 gate compares against);
- two exports of an unchanged library are idempotent (anchors byte-identical;
  only as_of moves);
- disabled rows and observation/series tables never leak into the feed;
- ids are stable (primary-key derived, replayable across exports).
"""
from __future__ import annotations

import sqlite3

import pytest

from daas.fd_daas_mcp import catalog_export

DDL = """
CREATE TABLE indicator_rules (
  id INTEGER PRIMARY KEY, name TEXT, indicator_name TEXT, datasource TEXT,
  function_name TEXT, source_table TEXT, date_column TEXT, value_column TEXT,
  op TEXT, params_json TEXT, enabled INTEGER
);
CREATE TABLE sources (
  id INTEGER PRIMARY KEY, name TEXT, label TEXT, description TEXT, url TEXT,
  enabled INTEGER
);
CREATE TABLE entity_collection_items (
  id INTEGER PRIMARY KEY, collection_id INTEGER, entity_type TEXT, code TEXT,
  sort_order INTEGER
);
CREATE TABLE observations (id INTEGER PRIMARY KEY, value REAL);
"""


@pytest.fixture()
def seeded_db(tmp_path):
    db_path = tmp_path / "daas.db"
    with sqlite3.connect(db_path) as db:
        db.executescript(DDL)
        db.executemany(
            "INSERT INTO indicator_rules (id,name,indicator_name,datasource,function_name,"
            "source_table,date_column,value_column,op,params_json,enabled) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            [
                (1, "gdp_rule", "GDP", "nbs", "f1", "t", "d", "v", "sum", "{}", 1),
                (2, "cpi_rule", "CPI", "nbs", "f2", "t", "d", "v", "sum", "{}", 1),
                (3, "off_rule", "OFF", "nbs", "f3", "t", "d", "v", "sum", "{}", 0),
            ],
        )
        db.executemany(
            "INSERT INTO sources (id,name,label,description,url,enabled) VALUES (?,?,?,?,?,?)",
            [
                (1, "nbs", "国家统计局", "official stats", "https://nbs", 1),
                (2, "dead", "已下线源", "", "https://x", 0),
            ],
        )
        db.executemany(
            "INSERT INTO entity_collection_items (id,collection_id,entity_type,code,sort_order) VALUES (?,?,?,?,?)",
            [(1, 1, "region", "CN11", 0), (2, 1, "region", "CN31", 1)],
        )
        db.executemany("INSERT INTO observations (id,value) VALUES (?,?)", [(1, 3.14)])
        db.commit()
    return str(db_path)


def _anchors_without_asof(payload):
    return {k: v for k, v in payload.items() if k != "as_of"}


def test_count_matches_catalog_tables(seeded_db):
    payload = catalog_export.export_catalog(seeded_db)
    with sqlite3.connect(f"file:{seeded_db}?mode=ro", uri=True) as db:
        enabled_ind = db.execute("SELECT COUNT(*) FROM indicator_rules WHERE enabled=1").fetchone()[0]
        enabled_src = db.execute("SELECT COUNT(*) FROM sources WHERE enabled=1").fetchone()[0]
        ents = db.execute("SELECT COUNT(*) FROM entity_collection_items").fetchone()[0]
    expected = enabled_ind + enabled_src + ents
    assert len(payload["anchors"]) == expected == 5


def test_export_is_idempotent(seeded_db):
    first = catalog_export.export_catalog(seeded_db)
    second = catalog_export.export_catalog(seeded_db)
    assert _anchors_without_asof(first) == _anchors_without_asof(second)
    assert first["as_of"] and second["as_of"]


def test_disabled_and_series_never_leak(seeded_db):
    payload = catalog_export.export_catalog(seeded_db)
    names = {a["name"] for a in payload["anchors"]}
    assert "OFF" not in names and "已下线源" not in names
    assert all(a["kind"] in catalog_export.ANCHOR_KINDS for a in payload["anchors"])


def test_ids_are_stable_primary_key_derived(seeded_db):
    ids = {a["id"] for a in catalog_export.export_catalog(seeded_db)["anchors"]}
    assert ids == {"ind-1", "ind-2", "src-1", "ent-1", "ent-2"}


# ── attested-computation indicator face (paas knowledge-daas-attested 5.2) ──

OBS_DDL = """
CREATE TABLE observations (
  source TEXT, function_name TEXT, indicator TEXT, date TEXT, value TEXT
);
"""


@pytest.fixture()
def series_db(tmp_path):
    db_path = tmp_path / "daas.db"
    with sqlite3.connect(db_path) as db:
        db.executescript(OBS_DDL)
        db.executemany(
            "INSERT INTO observations (source,function_name,indicator,date,value) VALUES (?,?,?,?,?)",
            [
                ("astock", "hist", "600519_ma5", "2020-01-03", "1.1"),
                ("astock", "hist", "600519_ma5", "2020-01-02", "1.0"),
                ("astock", "hist", "600519_ma5", "2020-01-06", "1.2"),
                ("astock", "hist", "other", "2020-01-02", "9.9"),
            ],
        )
        db.commit()
    return str(db_path)


def test_export_indicator_deterministic_and_ordered(series_db):
    first = catalog_export.export_indicator(series_db, "600519_ma5")
    second = catalog_export.export_indicator(series_db, "600519_ma5")
    assert first == second
    assert [p["date"] for p in first["points"]] == ["2020-01-02", "2020-01-03", "2020-01-06"]
    assert first["count"] == 3


def test_export_indicator_limit_is_immutable_earliest_prefix(series_db):
    pinned = catalog_export.export_indicator(series_db, "600519_ma5", limit=2)
    with sqlite3.connect(series_db) as db:
        db.execute(
            "INSERT INTO observations (source,function_name,indicator,date,value) VALUES (?,?,?,?,?)",
            ("astock", "hist", "600519_ma5", "2020-01-07", "1.3"),
        )
        db.commit()
    # A later append must not move the pinned prefix; the unpinned tail moves.
    assert catalog_export.export_indicator(series_db, "600519_ma5", limit=2) == pinned
    assert catalog_export.export_indicator(series_db, "600519_ma5")["count"] == 4


def test_export_indicator_unknown_and_bad_limit(series_db):
    with pytest.raises(KeyError):
        catalog_export.export_indicator(series_db, "nope")
    with pytest.raises(ValueError):
        catalog_export.export_indicator(series_db, "600519_ma5", limit=0)


def test_serve_indicator_route_returns_result(series_db, monkeypatch):
    import threading

    import urllib.request

    monkeypatch.setenv("DAAS_CATALOG_TOKEN", "t0k")
    # .env (loaded by server.py at collection) may set HTTP_PROXY; bypass it so
    # the localhost request never routes through a proxy.
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    server = catalog_export._make_server(series_db, "127.0.0.1", 0)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}/indicators/600519_ma5?limit=2",
            headers={"Authorization": "Bearer t0k"},
        )
        with opener.open(req, timeout=5) as res:
            body = __import__("json").load(res)
        assert body["result"]["count"] == 2
        assert body["result"]["points"][0]["date"] == "2020-01-02"

        with pytest.raises(urllib.error.HTTPError) as unauth:
            opener.open(f"http://127.0.0.1:{port}/indicators/600519_ma5", timeout=5)
        assert unauth.value.code == 401
    finally:
        server.shutdown()
        server.server_close()
