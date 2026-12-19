# What's New

## CSharpDB 5.1.0

CSharpDB 5.1.0 brings Git-backed database deployments and a graphical
Performance Workbench to Studio. It also adds scheduled jobs, table profiling,
and new SQL Editor tools. These notes cover changes since v5.0.0.

### Deploy SQL migrations from Git

- Use [Database Projects](https://csharpdb.com/docs/database-projects.html)
  in Studio or the CLI's `csharpdb project` and `csharpdb deploy` commands to
  promote the same Git commit through separate environments. Draft migrations
  from **Compare / Deploy** and resolve any operations left as comments.
- Build an empty database from a verified baseline, or adopt a matching
  existing schema while preserving its rows and EF Core migration history.
- Review pending SQL, read-only prechecks, and schema drift since the last
  applied migration. Failed checks and unexpected drift block deployment.
  Applying a plan requires a clean, committed project and explicit approval
  for destructive changes.
- Each migration commits with its history entry. If a later migration fails,
  inspect the environment's history or export a JSON or HTML report to see
  exactly which changes committed.
- Desktop Studio uses your installed Git client to clone repositories,
  switch branches, review diffs, stage files, commit, pull, and push.
  Pulls require a fast-forward. Browser Studio uses checkouts and
  environment bindings configured by the administrator.

### Compare query plans and timings

- Open [Performance Workbench](https://csharpdb.com/docs/admin-ui.html#performance-workbench)
  from Tools or the SQL Editor. **Show plan** displays supported queries as
  an interactive operator tree without running them. **Run & measure**
  executes the selected read query once and shows estimated and actual row
  counts, loops, and inclusive time for each operator.
- Save a measurement before changing a query or adding an index. Compare
  two runs to see changes in access paths, row counts, and elapsed time
  without executing the SQL again. Studio pairs operators by tree position.
  The SQL Editor's **Estimate** action also offers a graph alongside the
  original diagnostic table.
- `EXPLAIN ANALYZE` now checks for cancellation as it reads rows. Canceling
  a measurement keeps the previous plan visible.

### Work in the SQL Editor

- In the [SQL Editor](https://csharpdb.com/docs/admin-ui.html#query-editor),
  search [query history](https://csharpdb.com/docs/admin-ui.html#query-history)
  by SQL or outcome and reopen a run in a new tab. Recording starts enabled
  and can be paused. Each connection, database, and route keeps up to 1,000
  entries from the last 90 days. Reuse [personal snippets](https://csharpdb.com/docs/admin-ui.html#sql-snippets)
  across databases.
- [Preview a table or column rename](https://csharpdb.com/docs/admin-ui.html#preview-rename)
  to review dependencies, blockers, and gaps in the analysis. Open the
  quoted `ALTER TABLE` statement in a new tab and run it when ready.
- [Compare captured results](https://csharpdb.com/docs/admin-ui.html#compare-results)
  to find added and removed rows, including duplicates. Choose a unique key
  to see before-and-after cell values. Each capture runs one read query.
  Results exceeding 100,000 rows or 64 MiB leave the previous capture intact.

### Compare and profile table data

- [Data Compare](https://csharpdb.com/docs/database-devops.html#data-compare)
  generates a complete synchronization script for one table in Studio and
  the CLI. Even with `--max-preview 0`, the script includes every insert,
  update, and delete. Review the totals before applying it.
- [Data Profiler](https://csharpdb.com/docs/data-profiler.html) shows nulls,
  repeated and common values, numeric ranges, and text and blob lengths.
  Export the profile as JSON. A limited scan describes only the rows examined.

### Schedule database jobs

[Jobs & Scheduling](https://csharpdb.com/docs/jobs-and-scheduling.html)
runs saved SQL queries, stored ETL pipelines, and backups. Choose a time zone,
preview upcoming runs in UTC, set a missed-run policy, and inspect run
history. New jobs start disabled. Activate the execution host to try a job
on demand, then enable it for scheduled runs. Desktop jobs run while Studio
has the database open. For unattended execution, use a running daemon.

### Upgrade and usage

- The runtime target remains .NET 11. Upgrade the daemon alongside Studio
  and the CLI for remote scheduling, result capture, and project deployment.
  Deployment verification requires the new `index_kind` column in `sys.indexes`.
- Each deployment targets one database file or one HTTP or gRPC daemon
  database. Table archives are read-only comparison inputs. Sharded databases
  and the standalone REST host do not run a scheduler.
- History, snippets, and saved measurements can contain SQL literals. They
  stay in the current browser profile for the Studio site or in the desktop
  user's local application data. Captured result rows last only until a
  database switch or the end of the session.

## CSharpDB 5.0.0

The CSharpDB runtime packages now target .NET 11. Retarget your application to
`net11.0` and update its deployment runtime before updating the packages.
Applications that still target .NET 10 can continue using CSharpDB 4.7.1.
Existing database and WAL files can be opened without conversion. The EF Core
provider and repository-local migration tool continue to use EF Core 10.0.14.

### Correctness and compatibility

- Transactions waiting for a conflicting commit now resume when that commit
  completes or rolls back, including when the notification arrives just before
  the waiting transaction suspends.
- Converting a floating-point value to DECIMAL preserves the previous rounding
  behavior for representable values. Conversions at or beyond either signed
  boundary of the decimal range raise an overflow error before rounding.
- The NativeAOT library keeps its existing filenames on Windows, Linux and macOS.
  Native clients can continue loading the same library names.

### Performance

In three paired Windows x64 runs with identical core-engine source, median
throughput on .NET 11 increased by 7.1% for cached primary-key reads, 4.2% for
full scans of 10,000 rows and 3.1% for in-memory inserts. Parser and durable-write
results varied across runs. The
[benchmark report](https://github.com/MaxAkbar/CSharpDB/blob/1833989ef17e3ba9985f4f82b76259601eb19a56/docs/design/dotnet11-benchmark-results-2026-11-14.md)
includes the workload definitions and individual comparisons.

## CSharpDB 4.7.1

CSharpDB 4.7.1 updates dependencies while preserving compatible OpenAPI,
CSV import, and EF Core tooling behavior. These notes cover changes since v4.7.0.

### Dependency and tooling updates

- Align the EF Core provider, adoption samples, tests, and repository-local
  `dotnet-ef` tool on 10.0.14 through the shared version property. Update the
  generated migration SQL corpus to the matching EF product version.
- Update ASP.NET Core and Microsoft extension packages to 10.0.14, retain the
  supported Microsoft.OpenApi 2.x dependency at 2.13.0, and keep CsvHelper at
  33.1.0 until its replacement parser API is separately adopted.
- Update OpenTelemetry packages to 1.20.1 and align the Prometheus exporter at
  1.20.1-beta.1. Update Scalar, gRPC code generation, desktop WebView2, and test
  tooling dependencies.
- Update the optional Microsoft Access worker's dependencies to 10.0.14 and
  the SQL Server adapter's PKCS and ScriptDom dependencies. Keep both workers'
  exact dependency inventories and third-party notices aligned with their bundles.

### Upgrade and scope

Database and WAL formats are unchanged. The custom TCP transport remains a
separate prototype; this patch does not claim a network performance improvement.

## CSharpDB 4.7.0

CSharpDB 4.7.0 establishes shared SDK and ADO.NET gRPC connection/session handling
and fixes archive-backed SQL in the compiled native library.
These notes cover changes since v4.6.6.

### Remote client foundation

- Share physical gRPC clients between SDK rentals and pooled ADO.NET connections
  with matching options. Bound pool capacity, honor cancellation while waiting,
  and isolate endpoints, credentials, routes, and caller-owned HTTP clients.
- Add explicit native HTTP/2 gRPC selection and experimental persistent command
  sessions for SQL and transactions. Existing Auto/unary defaults remain in
  place; streaming requires an explicit opt-in.
- Preserve transaction ownership, private temporary-table state, result schemas,
  and logical column types across rentals and sessions. Drain active operations
  before returning a client, reject stale rentals, and clean up unfinished
  transactions without automatically replaying commands after disconnect.
- Prevent a queued transaction begin from blocking a schema owner's commit or
  rollback. Cancel and drain pending begins during client disposal, and clean up
  transactions that cannot be registered after cancellation or shutdown.
- Preserve the selected gRPC call mode when Admin clones routed client options.

### Archive and dependency fixes

- Fix external archive table registration in the NativeAOT library by generating
  schema and manifest JSON metadata. Keep existing archive JSON bytes, enum
  validation, legacy omitted-field defaults, and explicit-null rejection.
- Add a published NativeAOT archive SQL smoke covering scans, primary-key lookup,
  declared types, and close/reopen persistence through the C API. Fail native
  publication on trimming or AOT warnings.
- Support private migration reject artifacts on Linux tmpfs, including RAM-backed
  temporary directories, while retaining owner, permission, link and ACL checks.
- Update the optional SQL Server migration adapter's PKCS dependency to 9.0.22
  and keep its exact bundle inventories and third-party notice aligned.
- Include all 27 solution test modules in the ordinary pull-request CI matrix.

### Scope and support

Persistent streaming remains experimental and opt-in. This release does not
include the custom TCP prototype or remote prepared-statement handles, and no
verified network performance improvement is claimed. The native archive smoke
checks the C API; it does not establish remote gRPC support under NativeAOT.
