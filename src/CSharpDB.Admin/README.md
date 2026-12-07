# CSharpDB.Admin

Blazor Server administration UI for CSharpDB databases.

`CSharpDB.Admin` is an application host, not a NuGet package. It wires the
shared `CSharpDB.Client` API into a tabbed browser UI for inspecting and editing
database objects.

## What This Project Provides

- object explorer for user tables, system tables, document collections, forms, reports, views,
  triggers, saved queries, and procedures
- table browsing with insert, update, delete, per-column `LIKE` placement and `=` filters,
  and schema views
- collection browsing with paged JSON document inspection, create, update,
  delete, and exact-key lookup
- table designer for creating tables
- SQL query tabs with paged results and guided SQL completions
- procedure editor and execution surface
- [Test Data Generator](https://csharpdb.com/docs/test-data-generator.html) for table/count selection,
  realistic fields, distributions, repeatable profiles, relationship-aware previews,
  and transactional appends through direct database connections
- Database Documenter for a searchable data
  dictionary, shared descriptions, and offline HTML/Markdown exports
- Data Profiler for read-only column statistics, common-value distributions,
  nulls, repeated values, numeric ranges, text/blob lengths, and JSON export
- [SQL Search & Dependencies](../../www/docs/sql-search-and-dependencies.html) for definition search,
  Uses/Used by evidence, an interactive dependency graph, and advisory column-impact assessment
- an Observability workspace for bounded live runtime, query, session,
  storage/WAL, and maintenance diagnostics
- storage inspection and maintenance views
- Compare / Deploy workspace for schema compare, data compare, drift reports,
  independent source/target selection, object-level schema script-out with
  related object options, direct table script-out actions from selected tables,
  script preview, and confirmation-gated script apply to writable database
  targets
- complete single-table data synchronization scripts in Compare / Deploy and
  data drift workflows, with independently bounded row previews and full
  insert/update/delete totals in the apply confirmation
- ETL pipeline designer, JSON package editor, stored pipeline catalog, and run
  history views
- [Jobs & Scheduling](../CSharpDB.Jobs/README.md) for saved SQL, pipelines, and
  backups, with host activation, schedule previews, cancellation, and durable history
- form designer and data-entry tabs from `CSharpDB.Admin.Forms`
- report designer and preview tabs from `CSharpDB.Admin.Reports`

## Data Profiler

Open **Data Profiler** from Tools or the command palette, or right-click a table
and choose **Profile Table**. Choose a row limit (1–100,000; default 10,000) and
select **Profile table**. The report labels complete and limited scans separately.
A limited scan describes the first rows returned; it is not a random sample and
does not estimate whole-table statistics.

Distinct and repeated counts exclude nulls. A repeated count is the number of
occurrences beyond the first of each value. Text comparison respects BINARY or
NOCASE collation. Numeric min/max preserve integer and decimal values; the mean
is approximate. Text lengths use UTF-16 units and blob lengths use bytes.

Common values show up to ten entries and percentages of all examined rows.
Tracking stops at 1,000 distinct values per column, or a value larger than 1,024
text units / 512 bytes. In those cases the report shows a distinct lower bound
and an explanation, and omits repeated counts and common values. Other statistics
continue across the examined rows. Tables up to 256 columns are supported.

Profiles run through the selected database and route, support cancellation, and
can be exported as JSON. Database changes clear the report; local data/schema
notifications mark it stale. External writes after the read are not monitored.
The profiler uses a limited SELECT and retains its result in memory; it is not a
streaming full-database analyzer. It never changes table data or schema.

## Runtime Model

The host registers one `ICSharpDbClient` through `DatabaseClientHolder`.

Configuration supports two shapes:

- direct embedded database access through `ConnectionStrings:CSharpDB`; local
  direct mode keeps a warm in-process database instance and opens it with
  hybrid incremental-durable options by default
- remote access through `CSharpDB:Transport` plus `CSharpDB:Endpoint`

Default `appsettings.json` uses direct mode:

```json
{
  "CSharpDB": {
    "Transport": "direct",
    "HostDatabase": {
      "OpenMode": "HybridIncrementalDurable",
      "ImplicitInsertExecutionMode": "ConcurrentWriteTransactions",
      "UseWriteOptimizedPreset": true,
      "HotTableNames": [],
      "HotCollectionNames": []
    }
  },
  "ConnectionStrings": {
    "CSharpDB": "Data Source=relational.db"
  }
}
```

In this Admin context, hybrid means a warm in-process database instance that
stays alive for the Admin app lifetime. It is still durable and persists to the
configured data source; it is not an in-memory-only mode. Set
`CSharpDB:HostDatabase:OpenMode` to `Direct` to use the plain direct open path
instead of `Database.OpenHybridAsync`.

The web listener starts before the configured database is initialized. A
background lifecycle service calls `ICSharpDbClient.GetInfoAsync()` with a
bounded attempt and publishes cached readiness while retaining the same warm
database instance for the Admin lifetime. Initialization failure leaves the
process live and the readiness probe unhealthy while retries continue.

`GET /healthz` remains the desktop launcher's shallow process/liveness probe
and always returns the compatibility `{ "status": "ok" }` response while the
process is serving HTTP. `GET /health/live` is the configurable standard
liveness route. `GET /health/ready` is separate: it returns `200` with
`{ "status": "healthy" }` only after database initialization, or `503` with
`{ "status": "unhealthy" }` otherwise. Neither endpoint queries the database
or exposes paths, SQL, credentials, timestamps, or exception details.

Admin health routes are configured under `CSharpDB:Observability:Health` with
`Enabled`, `LivenessPath`, `ReadinessPath`, and `ReadinessTimeout`. The two
paths must be distinct canonical absolute paths and cannot replace `/healthz`.

## Observability Workspace

Open **Observability** from the Tools navigation or command palette. The same
workspace uses the optional `ICSharpDbObservabilityClient` capability in
direct, HTTP, gRPC, and sharded modes; it does not reach into embedded engine
internals.

Automatic refresh runs only while the workspace is the active tab. Refreshes
are serialized, canceled on hide, database switch, or disposal, and retain a
fixed number of local numeric samples. Pause stops server polling while still
allowing manual refresh and stale-state updates. A new server instance,
database identity, counter epoch, or monotonic-counter reset clears the local
rate history.

Configure the Admin-only polling bounds under
`CSharpDB:Admin:Observability`:

```json
{
  "CSharpDB": {
    "Admin": {
      "Observability": {
        "RefreshInterval": "00:00:02",
        "MaximumRecords": 100,
        "SampleCapacity": 60,
        "StaleAfter": "00:00:10"
      }
    }
  }
}
```

Ordinary snapshots do not contain raw SQL or database paths. Query text is a
separate, explicit server-authorized reveal and is cleared when the workspace
is hidden, its scope changes, the database changes, or the component is
disposed. Only a complete raw-text reveal can create an editor draft for
`EXPLAIN ESTIMATE`; normalized text is shown as a non-runnable template. The
deep Storage Inspector is also an explicit action because it performs physical
inspection and may expose server-local paths.

The workspace reports `Disabled`, `Unsupported`, `Access denied`, and
`Unavailable` separately, including per-shard availability and bounded-history
or field truncation. Remote HTTP `401`/`403` and gRPC
`Unauthenticated`/`PermissionDenied` diagnostics failures are projected using
the safe typed observability-denied contract; remote response text is never
rendered.

## Running Locally

```powershell
dotnet run --project src/CSharpDB.Admin/CSharpDB.Admin.csproj
```

The development launch profile uses:

- `https://localhost:61816`
- `http://localhost:61817`

## Configuration Examples

Direct local warm database:

```powershell
$env:ConnectionStrings__CSharpDB = "Data Source=C:\data\app.db"
$env:CSharpDB__Transport = "direct"
dotnet run --project src/CSharpDB.Admin/CSharpDB.Admin.csproj
```

Plain direct file-open opt-out:

```powershell
$env:ConnectionStrings__CSharpDB = "Data Source=C:\data\app.db"
$env:CSharpDB__Transport = "direct"
$env:CSharpDB__HostDatabase__OpenMode = "Direct"
dotnet run --project src/CSharpDB.Admin/CSharpDB.Admin.csproj
```

gRPC daemon-backed database:

```powershell
$env:CSharpDB__Transport = "grpc"
$env:CSharpDB__Endpoint = "http://localhost:5820"
dotnet run --project src/CSharpDB.Admin/CSharpDB.Admin.csproj
```

## Project Layout

- `Program.cs` - Blazor host startup and database client wiring
- `Components/Layout` - shell layout, object explorer, tabs, and status UI
- `Components/Tabs` - table, collection, query, procedure, storage, pipeline,
  Compare / Deploy, form, and report tab surfaces
- `Components/Shared` - shared grid, editor, modal, context menu, and toast UI
- `Services` - tab manager, database holder, change notifications, modal, toast,
  and theme services
- `Helpers` - SQL formatting, highlighting, query paging, and query-designer SQL
  helpers

## Dependencies

- `CSharpDB.Client`
- `CSharpDB.DevOps`
- `CSharpDB.Admin.Forms`
- `CSharpDB.Admin.Reports`
- ASP.NET Core Razor Components

## Useful Commands

```powershell
dotnet build src/CSharpDB.Admin/CSharpDB.Admin.csproj
dotnet test tests/CSharpDB.Admin.Forms.Tests/CSharpDB.Admin.Forms.Tests.csproj
dotnet test tests/CSharpDB.Admin.Reports.Tests/CSharpDB.Admin.Reports.Tests.csproj
```
