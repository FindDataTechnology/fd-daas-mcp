"""Agent runner — executes scheduled tasks and records results."""

import logging
import os
import signal
import subprocess
import sys
import uuid
from datetime import datetime, timedelta, timezone
from typing import Optional

from sqlalchemy import delete
from sqlalchemy.exc import IntegrityError

from database import get_session
from models import Execution, Schedule, ScheduleClaim, Task
from registry import get_task

logger = logging.getLogger(__name__)

# A crashed replica leaves its claim row behind; only steal it after this long.
# shortcut: fixed lease, bump if a real task can run longer than an hour.
_CLAIM_LEASE = timedelta(hours=1)


class TaskFailure(RuntimeError):
    """A DB task exited non-zero, timed out, or could not run."""


def _claim(schedule_id: str) -> Optional[str]:
    """Take the shared run claim for a schedule. Returns an owner token, or
    None when another replica holds a live claim.

    The PK on schedule_claims.schedule_id makes the INSERT the atomic decision
    across processes; an in-process set cannot see sibling replicas."""
    now = datetime.now(timezone.utc)
    owner = uuid.uuid4().hex
    session = get_session()
    try:
        try:
            session.add(ScheduleClaim(schedule_id=schedule_id, owner=owner, claimed_at=now))
            session.commit()
            return owner
        except IntegrityError:
            session.rollback()
        # Claim exists: take it over only if its owner died and the lease expired.
        session.execute(delete(ScheduleClaim).where(
            ScheduleClaim.schedule_id == schedule_id,
            ScheduleClaim.claimed_at < now - _CLAIM_LEASE,
        ))
        session.add(ScheduleClaim(schedule_id=schedule_id, owner=owner, claimed_at=now))
        session.commit()
        return owner
    except IntegrityError:
        session.rollback()
        return None
    finally:
        session.close()


def _release(schedule_id: str, owner: str) -> None:
    """Drop our own claim; a re-claimed run by another replica is left alone."""
    session = get_session()
    try:
        session.execute(delete(ScheduleClaim).where(
            ScheduleClaim.schedule_id == schedule_id,
            ScheduleClaim.owner == owner,
        ))
        session.commit()
    finally:
        session.close()


def _run_db_task(task: Task) -> str:
    """Execute a DB-backed task as a subprocess. Returns stdout; raises
    TaskFailure on non-zero exit, timeout, or launch error.

    The task runs in its own session/process group so a timeout kills the
    whole tree, not just the shell (which would orphan grandchildren)."""
    logger.info("Running DB task '%s': %s", task.name, task.command)
    try:
        proc = subprocess.Popen(
            task.command,
            shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            text=True, start_new_session=True,
        )
    except Exception as e:  # noqa: BLE001 - surfaced as a failed execution
        logger.exception("DB task '%s' failed to start", task.name)
        raise TaskFailure(f"launch error: {type(e).__name__}: {e}") from e
    try:
        stdout, stderr = proc.communicate(timeout=task.timeout)
    except subprocess.TimeoutExpired as e:
        logger.error("DB task '%s' timed out after %ds", task.name, task.timeout)
        try:
            os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
        except Exception:  # noqa: BLE001 - group may already be gone
            proc.kill()
        proc.communicate()
        raise TaskFailure(f"timeout after {task.timeout}s") from e
    except Exception as e:  # noqa: BLE001 - surfaced as a failed execution
        logger.exception("DB task '%s' error", task.name)
        proc.kill()
        raise TaskFailure(f"{type(e).__name__}: {e}") from e
    if proc.returncode != 0:
        logger.error("DB task '%s' failed (rc=%d): %s", task.name, proc.returncode, stderr)
        raise TaskFailure(f"rc={proc.returncode}: {(stderr or '').strip()}")
    logger.info("DB task '%s' OK, %d chars", task.name, len(stdout or ""))
    return (stdout or "").strip()


def _resolve_task(task_name: str):
    """Resolve a task: DB first, then registry. Returns (callable_or_None, db_task_or_None)."""
    session = get_session()
    try:
        db_task = session.query(Task).filter(Task.name == task_name).first()
        if db_task is not None:
            return (lambda: _run_db_task(db_task), db_task)
    finally:
        session.close()

    try:
        return (get_task(task_name), None)
    except KeyError:
        return (None, None)


def execute_task(schedule_id: str) -> None:
    """Execute a scheduled task by its schedule_id.

    This is the entry point called by APScheduler when a job fires.
    It:
      1. Loads the schedule from DB
      2. Creates an execution record (status=pending)
      3. Resolves the task (DB tasks first, then registry)
      4. Runs the task
      5. Updates the execution record with results
      6. Updates schedule last_run_at
    """
    session = get_session()
    execution: Optional[Execution] = None
    claim_owner: Optional[str] = None

    try:
        schedule = session.query(Schedule).filter(Schedule.id == schedule_id).first()
        if schedule is None:
            logger.error("Schedule %s not found in database", schedule_id)
            return

        if not schedule.enabled:
            logger.info("Schedule %s is disabled, skipping", schedule_id)
            return

        claim_owner = _claim(schedule_id)
        if claim_owner is None:
            # Overlap: another run is in flight. Record it, do not run concurrently.
            logger.warning("Schedule %s already running, recording skipped", schedule_id)
            session.add(Execution(
                schedule_id=schedule_id,
                status="skipped",
                output="skipped: previous run still in flight",
                finished_at=datetime.now(timezone.utc),
            ))
            session.commit()
            return

        # Create execution record
        execution = Execution(
            schedule_id=schedule_id,
            status="running",
            started_at=datetime.now(timezone.utc),
        )
        session.add(execution)
        session.commit()

        logger.info("Executing schedule '%s' (task=%s, agent=%s)", schedule.name, schedule.task_name, schedule.agent)

        # Resolve and run the task
        task_func, db_task = _resolve_task(schedule.task_name)
        if task_func is None:
            raise KeyError(f"Task '{schedule.task_name}' not found in DB or registry")

        # If an agent is specified, log it — in the MVP the task function itself
        # handles agent invocation. Future: launch subprocess/claude agent here.
        if schedule.agent:
            logger.info("Agent mode: %s with prompt: %s", schedule.agent, schedule.prompt)

        result = task_func()

        # Mark execution as completed
        execution.status = "completed"
        execution.output = result
        execution.finished_at = datetime.now(timezone.utc)

        # Update schedule timestamps
        schedule.last_run_at = datetime.now(timezone.utc)

        session.commit()
        logger.info("Schedule '%s' completed successfully", schedule.name)

    except Exception as e:
        logger.exception("Schedule %s failed: %s", schedule_id, e)
        if execution:
            execution.status = "failed"
            execution.output = str(e)
            execution.finished_at = datetime.now(timezone.utc)
            session.commit()
    finally:
        if claim_owner is not None:
            _release(schedule_id, claim_owner)
        session.close()
