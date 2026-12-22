#!/usr/bin/env python3
"""幂等 SQLite → 共享 PostgreSQL 导入（fd-daas-mcp 中央元数据层）。

范围说明（与 commitment-registry / capability-catalog 两个脚本对齐）：
- 只迁 SQLAlchemy 模型在 ``Base.metadata`` 中声明的表。
- sqlite-vec 的 ``vec0`` 虚表、按股票代码动态生成的
  ``scraw_<code>_daily`` 行情表不在模型内，**不在本脚本范围**；前者依赖
  sqlite-vec / pgvector，后者体量大、需单独 bulk 方案（见迁移报告阻塞项）。

幂等性：每张表先 ``DELETE`` 再批量插入，重复跑行数与抽样摘要稳定。
对拍：行数一致 + 抽样行 JSON 的 SHA1 摘要一致。

用法::

    python scripts/import_sqlite_to_pg.py \
        --sqlite /path/to/daas.db \
        --pg-uri "$FD_DAAS_MCP_PG_URI"
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from datetime import date, datetime
from decimal import Decimal

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "daas-mcp"))
sys.path.insert(0, os.path.join(ROOT, "models"))

from sqlalchemy import BigInteger, Integer, create_engine, delete, func, inspect, select, text  # noqa: E402

from daas_database import _normalize_engine_url  # noqa: E402
from models import Base  # noqa: E402

BATCH = 500
SAMPLE = 50


def _jsonable(v):
    if v is None:
        return None
    if isinstance(v, (str, int, float, bool)):
        return v
    if isinstance(v, Decimal):
        return str(v)
    if isinstance(v, (datetime, date)):
        return v.isoformat()
    return repr(v)


def _digest(rows: list[dict], cols: list[str]) -> str:
    h = hashlib.sha1()
    for row in rows:
        rec = {c: _jsonable(row[c]) for c in cols}
        h.update(json.dumps(rec, sort_keys=True, ensure_ascii=False).encode())
    return h.hexdigest()


def _reset_serial(pe_conn, table) -> None:
    """把 SERIAL/自增主键序列重置到当前最大值（空表置 1，不再自增）。

    显式按 SQLite 的 id 写入后，PG 序列不会自动推进；不重置会导致后续
    应用自增插入时主键撞号。序列名约定 ``<table>_<pk>_seq``。
    仅对整数自增主键处理；String/UUID 主键（应用层生成）没有 PG 序列，跳过。
    """
    for col in table.columns:
        if not col.primary_key or not getattr(col, "autoincrement", True):
            continue
        if not isinstance(col.type, (Integer, BigInteger)):
            continue
        seq = f"{table.name}_{col.name}_seq"
        maxv = pe_conn.execute(
            select(func.max(col)).select_from(table)
        ).scalar()
        if maxv is None:
            pe_conn.execute(text(f"SELECT setval('{seq}', 1, false)"))
        else:
            pe_conn.execute(text(f"SELECT setval('{seq}', {int(maxv)}, true)"))


def _drop_orphan_fk(sc, table, rows: list[dict]) -> list[dict]:
    """把悬空外键置 NULL（仅可空列），对齐 PG 的 FK 约束。

    生产 SQLite 未强制外键，存在父行已删的引用（如 sources.category_id 指向
    空 categories）。PG 侧 `create_all` 建了 FK，直接插入会被拒。这里按父表
    实际存在的键过滤；解析不了的可空外键置 NULL（与 FK 自身 ondelete=SET NULL
    语义一致）。非空 FK 若悬空仍会让 PG 拒绝，不在本脚本兜底。
    """
    for fk in table.foreign_keys:
        parent_col = fk.column
        child_col = fk.parent
        if not child_col.nullable:
            continue
        parent_keys = {r[0] for r in sc.execute(select(parent_col))}
        for row in rows:
            v = row[child_col.name]
            if v is not None and v not in parent_keys:
                row[child_col.name] = None
    return rows


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--sqlite", required=True, help="源 SQLite 文件路径")
    ap.add_argument("--pg-uri", required=True, help="目标 PG URI（postgresql://…）")
    ap.add_argument("--tables", nargs="*", default=None, help="仅迁指定表（默认全部模型表）")
    args = ap.parse_args()

    sqlite_url = f"sqlite:///{args.sqlite}"
    pg_url = _normalize_engine_url(args.pg_uri)
    se = create_engine(sqlite_url)
    pe = create_engine(pg_url)

    # 确保 PG 侧 schema 存在（模型表幂等 DDL）
    Base.metadata.create_all(pe)

    tables = list(Base.metadata.sorted_tables)
    if args.tables:
        wanted = set(args.tables)
        tables = [t for t in tables if t.name in wanted]

    si = inspect(se)
    src_tables = set(si.get_table_names())
    all_ok = True

    for table in tables:
        if table.name not in src_tables:
            print(f"[{table.name}] SQLite 无源表，跳过")
            continue
        cols = [c.name for c in table.columns]
        col_expr = [table.c[c] for c in cols]
        # 稳定排序键：主键列；两侧按同一键序抽样，避免 rowid 顺序与 PG 物理顺序不一致造成假阳性。
        pk = [c.name for c in table.primary_key.columns] or cols[:1]
        order_expr = [table.c[c] for c in pk]

        with se.connect() as sc, pe.connect() as pc:
            srows = [
                dict(zip(cols, r))
                for r in sc.execute(select(*col_expr).order_by(*order_expr))
            ]
            srows = _drop_orphan_fk(sc, table, srows)
            n_sql = len(srows)

            # 幂等：先清空目标表，再批量写入
            pc.execute(delete(table))
            pc.commit()
            for i in range(0, n_sql, BATCH):
                pc.execute(table.insert(), srows[i : i + BATCH])
            pc.commit()
            _reset_serial(pc, table)
            pc.commit()

            n_pg = pc.execute(select(func.count()).select_from(table)).scalar()
            pg_rows = [
                dict(zip(cols, r))
                for r in pc.execute(select(*col_expr).order_by(*order_expr).limit(SAMPLE))
            ]
            sdig = _digest(srows[:SAMPLE], cols)
            pdig = _digest(pg_rows, cols)
            ok = n_sql == n_pg and sdig == pdig
            all_ok &= ok
            print(
                f"[{table.name}] sqlite={n_sql} pg={n_pg} "
                f"sample_digest={sdig[:12]} {'OK' if ok else 'FAIL'}"
            )

    if not all_ok:
        print("FAIL: 存在行数或抽样摘要不一致的表。")
        return 1
    print("OK: 全部表行数一致，抽样摘要对拍通过。")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
