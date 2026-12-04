# Proposal

## Why

`execute_task`'s overlap guard is the process-local `_INFLIGHT` set in
`cron-mcp/agent_runner.py`. APScheduler and that set live inside one process, so
two server replicas that both load the same enabled schedule each fire it and
each runs the task. A DB-backed task is already isolated into its own process
group (Popen + killpg), but nothing gives one replica the exclusive right to
start it.

Measured on the pre-fix tree: two worker processes released together on the same
schedule both executed the task (`task ran 2 times`).

## What Changes

- Add a `schedule_claims` table keyed by `schedule_id`. The primary-key INSERT is
  the atomic cross-process claim; the losing replica records a `skipped`
  `Execution` instead of running the task.
- A claim carries an owner token and `claimed_at`. Release deletes only the
  owner's own claim; a claim older than the lease is taken over, so a crashed
  replica cannot block a schedule forever.
- Replace the in-process `_INFLIGHT` set (subsumed by the DB claim).

## Impact

- `fd-daas-mcp/models/models.py`, `fd-daas-mcp/models/__init__.py`
  (`ScheduleClaim` table).
- `fd-daas-mcp/cron-mcp/agent_runner.py` (`_claim`/`_release`/`execute_task`).
- Tests: `fd-daas-mcp/tests/test_cron_cross_process_claim.py`.
- `schedule_claims` is created by `init_db()`'s `create_all`; existing databases
  gain the table without a column migration.
