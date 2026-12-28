"""Anonymous read-only solution-ops surface for the investment-research domain.

The investment-research FACET domain consumes this via the platform proxy.
It projects aggregate operational health from the DAAS PostgreSQL
(``FD_DAAS_MCP_PG_URI``): function registry, source registry, refresh-run
ledger (``daas_refresh_runs`` written by the CronJob bridge), gateway
upstreams, and the active ``scraw_*`` research data tables. No connection
strings, hostnames, tokens, prompts, or user data leave this process — counts,
timestamps, and status labels only.

历史表 ``datasources`` / ``executions`` / ``schedules`` / ``observations`` 是
DAAS 旧版 SQLite 调度面的字段，已在 PG 迁移后退役（其中 observations 停在
2026-11-27、schedules 里只有 2026-11-16 的探测残留）。当前管线的事实来源是
``sources`` + ``scraw_<code>_daily`` + ``daas_refresh_runs``；若继续监控旧表
会把正常在跑的 CronJob 误报成红色。
"""
from __future__ import annotations

import os
import time
from datetime import datetime, timezone

from starlette.responses import JSONResponse

OPS_PATH = "/api/solution/investment-research/ops"
OPS_SCHEMA = "solution-ops/v1"
DOMAIN = "investment-research"
SOURCE = "fd-daas-mcp:daas-postgres"

#: 受监控的 CronJob 类型（由 deploy 仓库 all-services/prod/daas-astock-*.yaml 驱动）
ACTIVE_REFRESH_KINDS = ("astock-refresh", "astock-index-refresh")
#: CronJob 工作日刷新；超过 7 天没有成功执行即视为过期未跑
REFRESH_OVERDUE_DAYS = 7


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _iso(dt) -> str | None:
    if dt is None:
        return None
    if isinstance(dt, str):
        return dt
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _age_days(dt, now: datetime) -> float | None:
    if dt is None:
        return None
    if isinstance(dt, str):
        try:
            dt = datetime.fromisoformat(dt[:10]).replace(tzinfo=timezone.utc)
        except ValueError:
            return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return round(max(0.0, (now - dt.astimezone(timezone.utc)).total_seconds() / 86400.0), 1)


def _entry(cid, label, status, detail):
    return {"id": cid, "label": label, "ok": status != "fail", "status": status, "detail": detail}


def _rollup(items, noun):
    counts = {"pass": 0, "warn": 0, "fail": 0, "blocked": 0}
    for item in items:
        counts[item["status"]] = counts.get(item["status"], 0) + 1
    status = "fail" if counts["fail"] else "warn" if counts["warn"] else "pass"
    return {
        "status": status,
        "counts": counts,
        "summary": f"{len(items)} 项{noun}：pass {counts['pass']}、warn {counts['warn']}、fail {counts['fail']}、blocked {counts['blocked']}",
    }


def build_ops(stats: dict, db_ms: int | None, now: datetime | None = None) -> dict:
    now = now or _now()
    s = stats or {}
    exec_age = _age_days(s.get("last_exec_at"), now)
    scraw_age = _age_days(s.get("scraw_max_date"), now)

    def freshness_status(age):
        if age is None:
            return "fail"
        if age <= 7:
            return "pass"
        if age <= 30:
            return "warn"
        return "fail"

    exec_status = freshness_status(exec_age)
    scraw_status = freshness_status(scraw_age)
    overdue = int(s.get("schedules_overdue") or 0)
    enabled_schedules = int(s.get("schedules_enabled") or 0)
    all_schedules = int(s.get("schedules") or 0)
    sched_status = "pass" if overdue == 0 and enabled_schedules > 0 else ("warn" if enabled_schedules == 0 else "fail")
    ds = int(s.get("datasources") or 0)
    funcs = int(s.get("daas_functions") or 0)
    tables = int(s.get("scraw_tables") or 0)
    observations = int(s.get("observations") or 0)
    obs_status = "pass" if observations > 0 and tables > 0 else ("warn" if tables > 0 else "fail")

    checks = [
        _entry("service_health", "DAAS PostgreSQL 探针", "pass" if db_ms is not None and db_ms < 5000 else "warn", f"DAAS 库可读（{db_ms if db_ms is not None else '?'}ms）"),
        _entry("function_registry", "取数函数注册表", "pass" if funcs > 0 else "fail", f"{funcs} 个 DAAS 函数"),
        _entry("datasource_registry", "数据源登记", "pass" if ds > 0 else ("warn" if funcs > 0 else "fail"), f"{ds} 个已登记数据源 · {tables} 张 scraw 研究表"),
        _entry("execution_freshness", "刷新执行台账新鲜度", exec_status,
               f"最近刷新 {(_iso(s.get('last_exec_at')) or '无')[:10]}（{exec_age if exec_age is not None else '?'} 天前） · 近 7 天 {int(s.get('exec_7d') or 0)} 次 · 累计 {int(s.get('executions') or 0)} 次（成功 {int(s.get('exec_completed') or 0)} / 失败 {int(s.get('exec_failed') or 0)}）"),
        _entry("schedule_health", "调度任务健康", sched_status,
               f"在营 CronJob {enabled_schedules}/{all_schedules} · 过期未跑 {overdue} 个 · 最近成功运行 {(_iso(s.get('last_schedule_run_at')) or '无')[:10]}"),
        _entry("gateway_upstreams", "网关上游", "pass" if int(s.get("upstreams_enabled") or 0) > 0 else "warn", f"启用上游 {int(s.get('upstreams_enabled') or 0)}/{int(s.get('upstreams') or 0)}"),
        _entry("observation_coverage", "研究观测覆盖", obs_status,
               f"scraw 研究表共 {observations} 行 · 覆盖 {tables} 张表"),
        _entry("research_data_freshness", "研究数据表新鲜度", scraw_status,
               f"scraw 表最新日期 {s.get('scraw_max_date') or '无'}（{scraw_age if scraw_age is not None else '?'} 天前） · 阈值 ≤ 7 天"),
    ]
    signals = [
        {"id": "service:daas-mcp", "label": "DAAS MCP 服务", "ok": db_ms is not None, "status": "pass" if db_ms is not None and db_ms < 5000 else "fail", "detail": f"DAAS 库可读 · {db_ms if db_ms is not None else '?'}ms"},
        {"id": "data:execution_freshness", "label": "刷新执行台账新鲜度", "ok": exec_status != "fail", "status": exec_status, "detail": f"最近刷新 {(_iso(s.get('last_exec_at')) or '无')[:10]}（{exec_age if exec_age is not None else '?'} 天前） · 近 7 天 {int(s.get('exec_7d') or 0)} 次"},
        {"id": "data:schedule_health", "label": "调度任务健康", "ok": sched_status != "fail", "status": sched_status, "detail": f"在营 CronJob {enabled_schedules} 个 · 过期未跑 {overdue} 个"},
        {"id": "data:research_freshness", "label": "研究数据新鲜度", "ok": scraw_status != "fail", "status": scraw_status, "detail": f"scraw 最新日期 {s.get('scraw_max_date') or '无'}（{scraw_age if scraw_age is not None else '?'} 天前）"},
        {"id": "data:observation_coverage", "label": "研究观测覆盖", "ok": obs_status != "fail", "status": obs_status, "detail": f"scraw 观测共 {observations} 行 · 覆盖 {tables} 张表"},
    ]
    ev = _rollup(checks, "检查")
    mon = _rollup(signals, "信号")
    iso = _iso(now)
    metrics = [
        {"id": "daas_functions", "label": "DAAS 函数数", "value": funcs, "status": "pass" if funcs > 0 else "fail", "threshold": "> 0", "source": SOURCE},
        {"id": "daas_datasources", "label": "已登记数据源", "value": ds, "status": "pass" if ds > 0 else "warn", "threshold": "> 0", "source": SOURCE},
        {"id": "daas_executions_total", "label": "累计刷新执行次数", "value": int(s.get("executions") or 0), "status": "pass" if int(s.get("executions") or 0) > 0 else "warn", "threshold": "观测", "source": SOURCE},
        {"id": "daas_executions_7d", "label": "近 7 天刷新次数", "value": int(s.get("exec_7d") or 0), "status": exec_status, "threshold": "> 0", "source": SOURCE},
        {"id": "daas_schedules_overdue", "label": "过期未跑 CronJob", "value": overdue, "status": sched_status, "threshold": "= 0", "source": SOURCE},
        {"id": "daas_observations", "label": "scraw 观测行数", "value": observations, "status": obs_status, "threshold": "> 0", "source": SOURCE},
        {"id": "daas_scraw_tables", "label": "scraw 研究表数", "value": tables, "status": "pass" if tables > 0 else "warn", "threshold": "> 0", "source": SOURCE},
    ]
    return {
        "schema": OPS_SCHEMA,
        "domain": DOMAIN,
        "generated_at": iso,
        "available": True,
        "source": SOURCE,
        "evaluation": {"available": True, "status": ev["status"], "source": SOURCE, "generated_at": iso, "summary": ev["summary"], "counts": ev["counts"], "checks": checks},
        "monitoring": {"available": True, "status": mon["status"], "source": SOURCE, "generated_at": iso, "summary": mon["summary"], "counts": mon["counts"], "signals": signals},
        "metrics": metrics,
    }


def _load_stats(conn) -> dict:
    from psycopg import sql as psql

    cur = conn.cursor()
    cur.execute(
        """
        SELECT
          (SELECT count(*) FROM daas_functions)::int AS daas_functions,
          (SELECT count(*) FROM sources)::int AS datasources,
          (SELECT count(*) FROM gateway_upstreams)::int AS upstreams,
          (SELECT count(*) FROM gateway_upstreams WHERE enabled)::int AS upstreams_enabled,
          (SELECT count(*) FROM information_schema.tables
             WHERE table_schema = 'public' AND table_name LIKE 'scraw\\_%\\_daily')::int AS scraw_tables
        """
    )
    cols = [d.name for d in cur.description]
    stats = dict(zip(cols, cur.fetchone()))

    cur.execute(
        """
        SELECT table_name FROM information_schema.tables
         WHERE table_schema = 'public' AND table_name LIKE 'scraw\\_%\\_daily'
         ORDER BY table_name
        """
    )
    tables = [r[0] for r in cur.fetchall()]
    if tables:
        union_max = psql.SQL(" UNION ALL ").join(
            psql.SQL("SELECT max(date::text) AS d FROM {}").format(psql.Identifier(t)) for t in tables
        )
        cur.execute(psql.SQL("SELECT max(d) FROM ({}) AS x").format(union_max))
        stats["scraw_max_date"] = cur.fetchone()[0]
        # Active observation volume = rows across all scraw research tables.
        total_rows = 0
        for t in tables:
            cur.execute(psql.SQL("SELECT count(*) FROM {}").format(psql.Identifier(t)))
            total_rows += int(cur.fetchone()[0])
        stats["observations"] = total_rows
        stats["observation_max_date"] = stats["scraw_max_date"]
    else:
        stats["scraw_max_date"] = None
        stats["observations"] = 0
        stats["observation_max_date"] = None

    # Refresh-run ledger (written by sync_scraw_to_pg.py in both CronJobs).
    cur.execute("SELECT to_regclass('public.daas_refresh_runs') IS NOT NULL")
    has_ledger = bool(cur.fetchone()[0])
    if has_ledger:
        cur.execute(
            """
            SELECT
              count(*)::int AS executions,
              count(*) FILTER (WHERE status = 'completed')::int AS exec_completed,
              count(*) FILTER (WHERE status = 'failed')::int AS exec_failed,
              count(*) FILTER (WHERE started_at >= now() - interval '7 days')::int AS exec_7d,
              max(started_at) AS last_exec_at
            FROM daas_refresh_runs
            """
        )
        row = cur.fetchone()
        stats.update(
            executions=row[0], exec_completed=row[1], exec_failed=row[2],
            exec_7d=row[3], last_exec_at=row[4],
        )
        cur.execute(
            """
            SELECT kind, max(finished_at)
              FROM daas_refresh_runs
             WHERE status = 'completed' AND kind = ANY(%s)
             GROUP BY kind
            """,
            (list(ACTIVE_REFRESH_KINDS),),
        )
        last_by_kind = {r[0]: r[1] for r in cur.fetchall()}
        now = _now()
        overdue = 0
        last_schedule = None
        for kind in ACTIVE_REFRESH_KINDS:
            dt = last_by_kind.get(kind)
            if dt is not None:
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                if last_schedule is None or dt > last_schedule:
                    last_schedule = dt
                if (now - dt).total_seconds() > REFRESH_OVERDUE_DAYS * 86400:
                    overdue += 1
            else:
                overdue += 1
        stats["schedules"] = len(ACTIVE_REFRESH_KINDS)
        stats["schedules_enabled"] = len(ACTIVE_REFRESH_KINDS)
        stats["schedules_overdue"] = overdue
        stats["last_schedule_run_at"] = last_schedule
    else:
        now = _now()
        stats.update(
            executions=0, exec_completed=0, exec_failed=0, exec_7d=0,
            last_exec_at=None, schedules=len(ACTIVE_REFRESH_KINDS),
            schedules_enabled=len(ACTIVE_REFRESH_KINDS),
            schedules_overdue=len(ACTIVE_REFRESH_KINDS), last_schedule_run_at=None,
        )
    return stats


def ops_endpoint(_request) -> JSONResponse:
    """Starlette endpoint (sync → runs in the threadpool, no event-loop block)."""
    dsn = (os.environ.get("FD_DAAS_MCP_PG_URI") or "").strip()
    if not dsn:
        return JSONResponse(
            {"schema": OPS_SCHEMA, "domain": DOMAIN, "available": False, "error": "solution-ops unavailable"},
            status_code=503,
        )
    try:
        import psycopg

        t0 = time.monotonic()
        with psycopg.connect(dsn) as conn:
            stats = _load_stats(conn)
        db_ms = int((time.monotonic() - t0) * 1000)
        payload = build_ops(stats, db_ms)
        resp = JSONResponse(payload)
        resp.headers["Cache-Control"] = "no-store, max-age=0"
        resp.headers["Access-Control-Allow-Origin"] = "*"
        resp.headers["X-Content-Type-Options"] = "nosniff"
        return resp
    except Exception as exc:  # noqa: BLE001 - never leak DSNs to callers
        import logging

        logging.getLogger("fd-daas-mcp").warning("investment-research ops failed: %s", type(exc).__name__)
        return JSONResponse(
            {"schema": OPS_SCHEMA, "domain": DOMAIN, "available": False, "error": "solution-ops unavailable"},
            status_code=503,
        )