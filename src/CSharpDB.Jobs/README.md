# Jobs & Scheduling

`CSharpDB.Jobs` runs one action per job: saved SQL, a stored ETL pipeline, or a
database backup. Studio hosts local jobs beside its existing database client;
remote Studio connections delegate to the daemon. Direct SDK clients do not
automatically start a worker. Sharded databases and the standalone REST host
do not run a scheduler in this version.

## Using Studio

1. Open **Tools → Jobs & Scheduling**, or use **Schedule saved query**,
   **Schedule** beside a stored pipeline, or **Schedule backup** in Storage.
2. Choose the saved source or an existing absolute backup directory on the
   execution host. New jobs are saved disabled.
3. Choose a schedule, explicit time zone, missed-run policy, and timeout.
   **Validate & preview** checks the current source and shows five occurrences.
4. Select **Activate on this host** for this database, then enable individual jobs.
   **Run now** also works for disabled jobs on an activated, ready host.
5. Inspect history for the source snapshot, settings, SHA256, ETL run ID, counts,
   backup/manifest paths, and errors. **Rerun latest** creates a new manual run.

Closing the desktop app or switching databases stops dispatch and cancels/drains
the current local action. Closing only a browser tab leaves its Studio host
running. Closing a remote Studio connection leaves daemon jobs running.
Deactivating a host pauses dispatch; queued work remains. Disabling or
archiving a job cancels its queued work; cancel an active run separately.

## Time and failure semantics

- Once, UTC-anchored fixed intervals (minimum one minute), daily, selected
  weekdays, and five-field cron are supported. Time-zone IDs must exist on the
  execution host; there is no fallback to a different zone.
- Cron uses [Cronos 0.13.0](https://www.nuget.org/packages/Cronos/0.13.0).
  Seconds, macros, and `H` jitter are excluded. Day-of-month and weekday use AND.
  Daily spring gaps shift forward to the first valid time; daily fall repeats
  execute once. Interval cron expressions can run in both repeated offsets.
- Dispatch polls every 15 seconds with a 60-second lateness allowance. An overdue
  backlog is recorded as one missed interval. **Skip** drops that backlog;
  **Catch up once** queues only its latest occurrence.
- One action executes per database. Each job has at most one queued or running
  occurrence. Further due occurrences are recorded as skipped while that job is
  active. Manual request keys deduplicate submissions within retained history.
- The occurrence and next scheduled time commit together before dispatch.
  Running records found after restart become **Interrupted**, with uncertain
  effects, and are never replayed. Never-started queued work can resume.
- Timeout defaults to 30 minutes. Cancellation is cooperative: the execution
  slot and owner lock remain held until the action actually stops. SQL batches
  and ETL retain their normal transaction boundaries; failure, timeout, and
  cancellation can leave partial effects. There are no automatic retries.
- At dispatch, SQL and pipelines resolve their latest saved source. The resolved
  content, revision where available, hash, and settings are persisted before
  executing. Missing sources fail; there is no fallback to an older snapshot.
  SQL result rows are discarded from history (the existing SQL client still
  materializes them during execution).
- Backups always request a manifest, use timestamp/run-ID filenames, and refuse
  existing destinations. Paths and pipeline callbacks are evaluated on the host.
  Callback registries and policies are supplied by that host.
- Completed history is retained for 90 days and up to 1,000 records per job.
  Active runs are never pruned. Backup files are never removed by the scheduler.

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

## SDK and transports

Cast a remote SDK client to the optional `ICSharpDbJobsClient` and call
`GetJobsStatusAsync` first. Unsupported/older servers report `Supported = false`.
REST and typed gRPC use the host's existing API-key policy.

| REST endpoint under `/api/jobs` | Action |
| --- | --- |
| `GET /status` | Capability, readiness, host activation, queue and last error |
| `POST /activation` | `{ "activated": true }` |
| `GET /?includeArchived=false` | List jobs |
| `PUT /` | Create/edit a `JobDefinition`; revision checked for edits |
| `POST /validate` | Validate a definition and preview five times |
| `POST /{id}/enabled` | `{ "enabled": true }` |
| `POST /{id}/archive` | Archive and cancel queued occurrences |
| `POST /{id}/run` | `{ "requestKey": "unique-client-request" }` |
| `POST /runs/{runId}/cancel` | Request cancellation |
| `GET /runs?jobId=…&offset=0&limit=50` | History page, maximum 100 records |

`TimeProvider` and `IJobExecutor` allow deterministic runtime tests. Tests cover
DST, atomic-claim rollback, recovery, deduplication, source changes, backups,
pipeline links, cancellation, timeout, host switching, UI creation, and both
remote transports. With the .NET 11 SDK, builds of the daemon/test host graph
may require `-p:EnableHotReloadInRuntimeConfigDevFile=false` to avoid its inherited
development hot-reload asset endpoint error.
