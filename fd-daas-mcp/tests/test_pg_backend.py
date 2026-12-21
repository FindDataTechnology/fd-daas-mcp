"""PG 后端往返冒烟（共享 PostgreSQL）。

仅当环境变量 ``FD_DAAS_MCP_PG_URI`` 非空时运行；未设置时整体 skip，
保证本地 SQLite 回退路径与 CI 不依赖共享 PG。
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

_FD_HOME = Path(__file__).resolve().parents[1]
for _sub in ("daas-mcp", "models"):
    _p = _FD_HOME / _sub
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

import daas_database as D  # noqa: E402
from models import Rule  # noqa: E402

pytestmark = pytest.mark.skipif(
    not os.environ.get("FD_DAAS_MCP_PG_URI"),
    reason="FD_DAAS_MCP_PG_URI 未设置，跳过 PG 冒烟",
)


def test_pg_create_schema_and_crud():
    db = D.Database()
    assert db.resolved_url.startswith("postgresql+psycopg")

    session = db.get_session()
    try:
        rule = Rule(
            name="pg-test-rule",
            rule_type="json",
            target="entity_ids",
            config_json={"a": 1},
            description="PG 冒烟",
            enabled=True,
        )
        session.add(rule)
        session.commit()
        rid = rule.id

        got = session.query(Rule).filter(Rule.name == "pg-test-rule").one()
        assert got.id == rid
        assert got.config_json == {"a": 1}

        session.delete(got)
        session.commit()
        assert session.query(Rule).filter(Rule.name == "pg-test-rule").count() == 0
    finally:
        session.close()
