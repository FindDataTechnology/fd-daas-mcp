# cron-scheduling Specification

## Purpose
Cron scheduling across server replicas: one fire, one execution.

## Requirements

### Requirement: A scheduled run MUST be claimed atomically across replicas

When more than one server process fires the same enabled schedule, exactly one
process SHALL execute the task. The claim SHALL be kept in the shared database,
not in process memory. A process that loses the claim SHALL record an
`Execution` with status `skipped` and SHALL NOT run the task.

#### Scenario: Two replicas fire the same schedule

- **WHEN** two server processes call `execute_task` for the same schedule at the
  same time
- **THEN** the task runs exactly once across both processes
- **AND** exactly one `Execution` row is `completed` and one is `skipped`

#### Scenario: A crashed replica does not block the schedule

- **WHEN** a claim's owner exits without releasing it and the claim is older than
  the lease
- **THEN** the next fire takes over the claim and executes the task

#### Scenario: A released claim lets the next fire run

- **WHEN** a claim is released normally
- **THEN** a subsequent fire claims the schedule and executes the task
