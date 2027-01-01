# Cron Workflows

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](usage.md)

Cron Workflows run on a recurring calendar or interval. Set `cronSchedule` when starting a Workflow to create a chain of runs with the same Workflow ID.

## Schedule syntax

The standard expression has five fields for minute, hour, day of month, month, and day of week. Names such as `MON` and `JAN`, ranges, lists, and steps are supported.

| Expression | Meaning |
| --- | --- |
| `0 9 * * MON-FRI` | Weekdays at 09:00 UTC |
| `TZ=Etc/GMT-1 0 9 * * MON-FRI` | Weekdays at 09:00 at UTC+01:00 |
| `@daily` | Every day at midnight |
| `@every 15m` | Every 15 minutes |

`CRON_TZ=` is also supported. Calendar expressions with restricted day-of-month and day-of-week fields match either field. Intervals are rounded down to whole seconds, with a minimum of one second.

## Run lifecycle

The server creates the first run immediately and records its next task delay in `WorkflowExecutionStarted`. Signals received during the delay are recorded and delivered with the first Workflow Task.

When a run completes, the next run is created with its first task delayed until the next occurrence. A failed run follows its retry policy first when applicable, then resumes the cron chain. The next run can read the last successful completion result and the preceding failure. Workflow execution timeouts apply across the chain.
