# CSharpDB.Jobs

The scheduler executes saved SQL, stored ETL pipelines, and backups using the
database client supplied by Studio or the daemon. Each database runs one action
at a time. The project references `CSharpDB.Client` for job contracts and uses
Cronos 0.13.0 for calendar schedules. For host setup, operating instructions,
and API routes, see [Jobs & Scheduling](https://csharpdb.com/docs/jobs-and-scheduling.html).

## Ownership and storage

The scheduler uses the already-open database client and an exclusive
`<database>.jobs.lock` file. Versioned `__jobs_meta`, `__jobs_definitions`,
`__jobs_schedule`, and `__jobs_runs` tables are registered as internal metadata
and hidden from normal user-table discovery. Job definitions and run history
travel with the database. Host activation does not: it is stored under the host
account's local application-data directory at `CSharpDB/Jobs`, keyed by machine,
host kind, canonical path, and catalog identity. A copied database at a different
path or host must be explicitly activated.

Desktop shutdown uses the existing loopback/token boundary and a 30-second
graceful drain before its process-kill fallback. An action that cannot stop
within that window will be marked interrupted on the next startup.

## Development and tests

`JobScheduleEvaluator` calculates due times. `JobsRuntime` commits each
occurrence and its next scheduled time together before dispatch. `JobExecutor`
records the resolved source and settings before executing the action.

`TimeProvider` and `IJobExecutor` allow deterministic runtime tests. Tests cover
DST, atomic-claim rollback, recovery, deduplication, source changes, backups,
pipeline links, cancellation, timeout, host switching, UI creation, and both
remote transports. With the .NET 11 SDK, builds of the daemon/test host graph
may require `-p:EnableHotReloadInRuntimeConfigDevFile=false` to avoid its inherited
development hot-reload asset endpoint error.
