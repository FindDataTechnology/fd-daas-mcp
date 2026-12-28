#!/usr/bin/env python3
"""Mirror refreshed scraw research tables from the staging SQLite DB into shared PG.

Why this exists: ``fd-daas-mcp`` moved its runtime store to shared PostgreSQL
(``FD_DAAS_MCP_PG_URI``), while the weekday refresh CronJobs
(``daas-astock-refresh`` / ``daas-astock-index-refresh``) still stage new bars
into the local SQLite ``daas.db`` on the PVC. Without this bridge the API reads
PG while the cron writes SQLite; the two drift apart silently.

Semantics (strictly append-only for daily bars):
  * discover every ``scraw_<code>_daily`` table present in both SQLite and PG;
  * read the current PG ``max(date)`` watermark and pull only rows with
    ``date > watermark`` from SQLite (never updates/deletes history);
  * insert with ``ON CONFLICT (date) DO NOTHING`` so re-running is idempotent;
  * upsert ``scraw_configs`` by id (caliber/route record; updated_at wins).

The script also maintains ``daas_refresh_runs`` — a real run ledger for each
CronJob invocation (started/finished/status/row counts/upstream rc). The
investment-research solution-ops read model uses that ledger for execution and
schedule freshness so retired legacy tables (``executions``/``schedules``) are
no longer mistaken for the live pipeline.

Usage (from CronJob):
    python3 sync_scraw_to_pg.py --sqlite /app/fd-daas-mcp/data/daas.db \
        --kind astock-refresh --upstream-rc $rc
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sqlite3
import sys
import time
from datetime import datetime
from pathlib import Path

TABLE_RE = re.compile(r"^scraw_[A-Za-z0-9]+_daily$")
DEFAULT_SQLITE = "/app/fd-daas-mcp/data/daas.db"
DEFAULT_PG_ENV = "FD_DAAS_MCP_PG_URI"


def _connect_sqlite(path: str) -> sqlite3.Connection:
    p = Path(path)
    if not p.is_file():
        raise FileNotFoundError(f"sqlite staging DB not found: {p}")
    con = sqlite3.connect(f"{p.resolve().as_uri()}?mode=ro", uri=True)
    con.row_factory = sqlite3.Row
    return con


def _ensure_ledger(pg) -> None:
    with pg.cursor() as cur:
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS daas_refresh_runs (
                id bigserial PRIMARY KEY,
                kind text NOT NULL,
                started_at timestamptz NOT NULL DEFAULT now(),
                finished_at timestamptz,
                status text NOT NULL DEFAULT 'running',
                tables_synced integer NOT NULL DEFAULT 0,
                rows_inserted bigint NOT NULL DEFAULT 0,
                upstream_rc integer NOT NULL DEFAULT 0,
                detail text
            )
            """
        )
    pg.commit()


def _pg_daily_tables(pg) -> set[str]:
    with pg.cursor() as cur:
        cur.execute(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema='public' AND table_name LIKE 'scraw\\_%\\_daily'"
        )
        return {r[0] for r in cur.fetchall()}


def _sync_table(pg, lite: sqlite3.Connection, table: str) -> tuple[int, int]:
    """Copy rows newer than PG max(date). Returns (rows_seen, rows_inserted)."""
    with pg.cursor() as cur:
        cur.execute(f'SELECT max(date) FROM "{table}"')
        row = cur.fetchone()
        dmax = row[0] if row else None
        dmax_s = dmax.isoformat() if hasattr(dmax, "isoformat") else dmax

    if dmax_s:
        rows = lite.execute(
            f'SELECT date, "Open", "High", "Low", "Close", "Volume" FROM "{table}" '
            "WHERE date > ? ORDER BY date",
            (dmax_s,),
        ).fetchall()
    else:
        rows = lite.execute(
            f'SELECT date, "Open", "High", "Low", "Close", "Volume" FROM "{table}" '
            "ORDER BY date"
        ).fetchall()
    if not rows:
        return 0, 0

    payload = [
        (r["date"], r["Open"], r["High"], r["Low"], r["Close"], r["Volume"])
        for r in rows
    ]
    with pg.cursor() as cur:
        cur.execute(f'SELECT count(*) FROM "{table}"')
        before = cur.fetchone()[0]
        cur.executemany(
            f'INSERT INTO "{table}" (date, "Open", "High", "Low", "Close", "Volume") '
            "VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT (date) DO NOTHING",
            payload,
        )
        cur.execute(f'SELECT count(*) FROM "{table}"')
        after = cur.fetchone()[0]
    pg.commit()
    return len(payload), int(after - before)


def _sync_configs(pg, lite: sqlite3.Connection) -> tuple[int, int]:
    """Upsert scraw_configs by id, preserving the newest updated_at row."""
    cols = {r[1] for r in lite.execute("PRAGMA table_info(scraw_configs)").fetchall()}
    if not {"id", "url", "name", "columns_json"}.issubset(cols):
        return 0, 0
    sel = "SELECT id, url, name, columns_json, created_at, updated_at FROM scraw_configs"
    rows = lite.execute(sel).fetchall()
    changed = 0
    with pg.cursor() as cur:
        for r in rows:
            raw_json = r["columns_json"]
            if raw_json is not None and not isinstance(raw_json, str):
                raw_json = json.dumps(raw_json, ensure_ascii=False)
            cur.execute(
                """
                INSERT INTO scraw_configs (id, url, name, columns_json, created_at, updated_at)
                VALUES (%s, %s, %s, %s::jsonb, %s, %s)
                ON CONFLICT (id) DO UPDATE SET
                  url = EXCLUDED.url,
                  name = EXCLUDED.name,
                  columns_json = EXCLUDED.columns_json,
                  updated_at = EXCLUDED.updated_at
                WHERE scraw_configs.updated_at IS NULL
                   OR (EXCLUDED.updated_at IS NOT NULL
                       AND EXCLUDED.updated_at > scraw_configs.updated_at)
                """,
                (
                    r["id"], r["url"], r["name"], raw_json,
                    r["created_at"], r["updated_at"],
                ),
            )
            changed += max(cur.rowcount, 0)
        # 显式带 id 插入后把序列推到 max(id)，避免未来自动 id 撞键。
        cur.execute("SELECT pg_get_serial_sequence('scraw_configs', 'id')")
        seq = cur.fetchone()[0]
        if seq:
            cur.execute("SELECT setval(%s, GREATEST((SELECT max(id) FROM scraw_configs), 1), true)", (seq,))
    pg.commit()
    return len(rows), changed


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--sqlite", default=DEFAULT_SQLITE, help="staging SQLite DB path")
    ap.add_argument("--pg-env", default=DEFAULT_PG_ENV, help="env var containing the PG DSN")
    ap.add_argument("--kind", default="manual", help="run kind (CronJob name)")
    ap.add_argument("--upstream-rc", type=int, default=0, help="exit code of the refresh script")
    args = ap.parse_args()

    dsn = (os.environ.get(args.pg_env) or "").strip()
    if not dsn:
        print(f"[sync-pg] ERROR: {args.pg_env} is not set", file=sys.stderr)
        return 2

    try:
        import psycopg

        lite = _connect_sqlite(args.sqlite)
        pg = psycopg.connect(dsn)
    except Exception as exc:  # noqa: BLE001 - never print the DSN
        print(f"[sync-pg] ERROR: cannot open DBs: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2

    started = time.monotonic()
    run_id = None
    errors: list[str] = []
    rows_inserted = 0
    tables_checked = 0
    tables_updated = 0
    try:
        _ensure_ledger(pg)
        with pg.cursor() as cur:
            cur.execute(
                "INSERT INTO daas_refresh_runs (kind, upstream_rc, status) "
                "VALUES (%s, %s, 'running') RETURNING id",
                (args.kind, args.upstream_rc),
            )
            run_id = cur.fetchone()[0]
        pg.commit()

        # SQLite LIKE has no default backslash escape, so the old
        # ``LIKE 'scraw\_%\_daily'`` pattern matched nothing.  GLOB is
        # SQLite-native and matches the scraw table naming exactly.
        lite_tables = sorted(
            r[0] for r in lite.execute(
                "SELECT name FROM sqlite_master WHERE type='table' "
                "AND name GLOB 'scraw_*_daily'"
            ).fetchall()
            if TABLE_RE.match(r[0])
        )
        pg_tables = _pg_daily_tables(pg)
        print(f"[sync-pg] kind={args.kind} sqlite_tables={len(lite_tables)} "
              f"pg_tables={len(pg_tables)} upstream_rc={args.upstream_rc}")

        for table in lite_tables:
            if table not in pg_tables:
                errors.append(f"{table}: missing in PG")
                continue
            try:
                seen, inserted = _sync_table(pg, lite, table)
                tables_checked += 1
                rows_inserted += inserted
                if inserted:
                    tables_updated += 1
                    print(f"[sync-pg] {table}: +{inserted} rows (seen {seen})")
            except Exception as exc:  # noqa: BLE001
                pg.rollback()
                errors.append(f"{table}: {type(exc).__name__}: {exc}")
                print(f"[sync-pg] ERROR {table}: {type(exc).__name__}: {exc}", file=sys.stderr)

        try:
            cfg_seen, cfg_changed = _sync_configs(pg, lite)
            print(f"[sync-pg] scraw_configs: {cfg_seen} seen, {cfg_changed} changed")
        except Exception as exc:  # noqa: BLE001
            pg.rollback()
            errors.append(f"scraw_configs: {type(exc).__name__}: {exc}")
            print(f"[sync-pg] ERROR scraw_configs: {type(exc).__name__}: {exc}", file=sys.stderr)

        status = "completed" if args.upstream_rc == 0 and not errors else "failed"
        detail = json.dumps(
            {
                "tables_checked": tables_checked,
                "tables_updated": tables_updated,
                "rows_inserted": rows_inserted,
                "errors": len(errors),
                "elapsed_ms": int((time.monotonic() - started) * 1000),
            },
            ensure_ascii=False,
        )
        with pg.cursor() as cur:
            cur.execute(
                "UPDATE daas_refresh_runs SET finished_at=now(), status=%s, "
                "tables_synced=%s, rows_inserted=%s, upstream_rc=%s, detail=%s "
                "WHERE id=%s",
                (status, tables_checked, rows_inserted, args.upstream_rc, detail, run_id),
            )
        pg.commit()
        print(f"[sync-pg] run={run_id} status={status} tables_updated={tables_updated} "
              f"rows_inserted={rows_inserted} errors={len(errors)} {detail}")
        return 0 if status == "completed" else 1
    finally:
        try:
            pg.close()
        finally:
            lite.close()


if __name__ == "__main__":
    raise SystemExit(main())