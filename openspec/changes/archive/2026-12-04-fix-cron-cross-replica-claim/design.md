# Design

## Claim by primary key

`schedule_claims.schedule_id` is the primary key. Claiming is an `INSERT`; the
database lets exactly one concurrent INSERT commit and raises `IntegrityError`
for the rest. That decision is atomic across processes and needs no explicit
transaction scope around the task run (holding a DB transaction for the task's
whole duration would block SQLite writers and idle a PG connection).

## Lease and takeover

A process can die between claim and release. `claimed_at` plus a fixed lease
(one hour, longer than any configured task timeout) lets the next fire delete an
expired claim and insert its own. Two replicas racing to take over the same
expired claim still collide on the INSERT, so only one wins. `owner` is a random
token so a late `finally` from the previous owner cannot delete the new claim.

## Rejected alternatives

- `UPDATE ... WHERE state='pending'`: there is no shared pending execution row;
  each fire creates its own `Execution`, so there is nothing to update atomically.
- Holding `SELECT ... FOR UPDATE` on the schedule row for the task duration:
  ties up a connection/transaction and serializes unrelated writers (SQLite).
