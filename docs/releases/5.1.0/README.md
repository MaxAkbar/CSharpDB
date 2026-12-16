# CSharpDB release notes (draft)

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
