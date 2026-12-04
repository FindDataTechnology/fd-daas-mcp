# Tasks

## 1. Prove the defect

- [x] 1.1 Cross-process test: two `execute_task` worker processes released
  together on one schedule.
- [x] 1.2 RED before the fix (HEAD 8eaa464): `task ran 2 times across two
  claimants` — both processes executed.

## 2. Fix

- [x] 2.1 `ScheduleClaim` table (PK `schedule_id`, `owner`, `claimed_at`).
- [x] 2.2 `_claim` is an atomic PK INSERT; loser records `skipped` and returns;
  `_release` deletes only the caller's owner token.
- [x] 2.3 Expired-lease takeover covered by a unit test (dead replica no longer
  blocks the schedule).

## 3. Verify

- [x] 3.1 GREEN: `pytest tests/test_cron_cross_process_claim.py
  tests/test_cron_tools.py` → 11 passed on commit `140479c`.
- [x] 3.2 `openspec validate fix-cron-cross-replica-claim --strict` green.
