"""Cross-process cron claim: two processes firing the same schedule MUST NOT
both execute the task.

The in-process ``_INFLIGHT`` set cannot see a sibling replica, so the claim has
to live in the shared database. Each worker process is started separately (the
same shape as two uvicorn replicas); both are released at once and one must be
recorded as ``skipped`` while only one runs the task.
"""
from __future__ import annotations

import os
import subprocess
import sys
import time
from pathlib import Path

import pytest

_FD_HOME = Path(__file__).resolve().parents[1]
_CRON_MCP = _FD_HOME / "cron-mcp"
sys.path.insert(0, str(_CRON_MCP))

import scheduler as cron_scheduler  # noqa: E402

cron_scheduler.load_schedules = lambda *a, **k: None  # type: ignore[assignment]
cron_scheduler.shutdown_scheduler = lambda *a, **k: None  # type: ignore[assignment]
import server as cron_server  # noqa: E402,F401  (runs init_db())
import database as cron_database  # noqa: E402
from models import Execution, Schedule, ScheduleClaim  # noqa: E402

_TASK = "zz_test_cross_claim_task"

_WORKER = r"""
import os, sys, time
sys.path.insert(0, os.environ["CRON_DIR"])
from database import init_db
init_db()
from registry import register_task
from agent_runner import execute_task

def _task():
    time.sleep(1.0)
    with open(os.environ["MARKER"], "a") as f:
        f.write("ran\n")
    return "ok"

register_task(os.environ["TASK"], _task)
open(os.environ["READY"], "w").close()
while not os.path.exists(os.environ["GO"]):
    time.sleep(0.01)
execute_task(os.environ["SID"])
"""


def _cleanup(sid: str) -> None:
    sess = cron_database.get_session()
    try:
        sess.query(Execution).filter(Execution.schedule_id == sid).delete()
        sess.query(ScheduleClaim).filter(ScheduleClaim.schedule_id == sid).delete()
        sess.query(Schedule).filter(Schedule.id == sid).delete()
        sess.commit()
    finally:
        sess.close()


def test_two_processes_claiming_same_schedule_run_once(tmp_path):
    sid = "zz-test-cross-claim"
    _cleanup(sid)
    sess = cron_database.get_session()
    try:
        sess.add(Schedule(
            id=sid, name="zz_test_cross_claim", cron_expr="*/5 * * * *",
            task_name=_TASK, enabled=1, timezone="UTC",
        ))
        sess.commit()
    finally:
        sess.close()

    marker = tmp_path / "marker.txt"
    go = tmp_path / "go"
    env = dict(os.environ)
    env.update({
        "CRON_DIR": str(_CRON_MCP), "TASK": _TASK, "SID": sid,
        "MARKER": str(marker), "GO": str(go),
    })

    procs = []
    try:
        for i in range(2):
            e = dict(env, READY=str(tmp_path / f"ready{i}"))
            procs.append(subprocess.Popen(
                [sys.executable, "-c", _WORKER], cwd=str(_FD_HOME), env=e,
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            ))
        deadline = time.time() + 30
        while time.time() < deadline:
            if all((tmp_path / f"ready{i}").exists() for i in range(2)):
                break
            if any(p.poll() is not None for p in procs):
                break
            time.sleep(0.02)
        (tmp_path / "go").touch()
        for p in procs:
            p.wait(timeout=30)
    finally:
        for p in procs:
            if p.poll() is None:
                p.kill()

    try:
        fails = [p.returncode for p in procs if p.returncode != 0]
        assert not fails, [(p.returncode, p.stderr.read()) for p in procs if p.returncode != 0]

        ran = marker.read_text().splitlines() if marker.exists() else []
        assert len(ran) == 1, f"task ran {len(ran)} times across two claimants"

        sess = cron_database.get_session()
        try:
            rows = sess.query(Execution).filter(Execution.schedule_id == sid).all()
            statuses = sorted(r.status for r in rows)
        finally:
            sess.close()
        assert statuses == ["completed", "skipped"], statuses
    finally:
        _cleanup(sid)


def test_expired_claim_from_a_dead_replica_is_taken_over():
    """A crashed replica's claim must not block the schedule forever."""
    sid = "zz-test-expired-claim"
    _cleanup(sid)
    try:
        # A registry build elsewhere in the session evicts bare group modules
        # from sys.modules; reimport with cron-mcp first so agent_runner's
        # ``from database import get_session`` resolves cron's, not workflow's.
        sys.path.insert(0, str(_CRON_MCP))
        sys.modules.pop("database", None)
        sys.modules.pop("agent_runner", None)
        import agent_runner

        sess = cron_database.get_session()
        try:
            sess.add(ScheduleClaim(
                schedule_id=sid, owner="dead-replica",
                claimed_at=agent_runner.datetime.now(agent_runner.timezone.utc)
                - agent_runner._CLAIM_LEASE * 2,
            ))
            sess.commit()
        finally:
            sess.close()

        owner = agent_runner._claim(sid)
        assert owner is not None
        agent_runner._release(sid, owner)
        assert agent_runner._claim(sid) is not None
    finally:
        _cleanup(sid)
