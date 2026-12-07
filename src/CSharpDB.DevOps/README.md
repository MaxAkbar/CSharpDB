# CSharpDB.DevOps

The Database Documenter services generate an
immutable data dictionary, persist revision-checked descriptions, and render
self-contained HTML or Markdown from saved metadata.

Shared database DevOps services for CSharpDB schema compare, data compare,
drift reporting, and preview script generation.

`CSharpDB.DevOps` is the implementation layer used by the CLI and Admin
Compare / Deploy workspace. It keeps compare and script behavior in one place
so command-line, embedded, and Admin workflows produce the same reports and SQL
previews.

## Overview

The project compares database-like targets without introducing a new storage
format or public transport. Targets are loaded through existing CSharpDB client,
engine, and table archive APIs, then normalized into report models that can be
shown in Admin, serialized by the CLI, or rendered as SQL preview scripts.

Current target types:

- CSharpDB databases through `ICSharpDbClient`
- Direct engine-backed clients, with richer metadata access when available
- `.csdbtable` table archives for read-only schema and data compare inputs

Current report types:

- `SchemaDiffReport` for schema differences
- `DataDiffReport` for keyed row differences
- `DriftReport` for combined schema and optional data drift
- `DataProfileReport` for bounded table and column statistics

## Main Components

### Data Profiler

`DataProfileService.ProfileAsync(client, options, ct)` reads a table through
`ICSharpDbClient` using a quoted SELECT with `LIMIT MaxRows + 1`. The extra row
only determines `HasMoreRows`; every statistic describes `RowsExamined`.
`DataProfileOptions` defaults to 10,000 rows, 1,000 distinct values per column,
and ten common values. The supported limits are 100,000 rows, 256 columns,
1,000 distinct values, and twenty common values.

Column reports include null counts and percentages, distinct non-null values,
repeated occurrences beyond the first, common-value counts, numeric min/max and
approximate mean, text/blob lengths, empty strings, and whitespace-only strings.
Text equality respects BINARY/NOCASE. Non-finite numbers are counted separately
and excluded from numeric ranges and means. Integer/decimal extrema are formatted
without conversion through floating point. Null percentages use all examined rows.

When distinct tracking exceeds its limit or encounters a string longer than
1,024 UTF-16 units or a blob over 512 bytes, `DistinctCount` and
`RepeatedValueCount` are null and `TopValues` is empty. `DistinctLowerBound` and
`FrequencyNotice` explain what is known. Value display labels are truncated;
equality uses complete values within the tracking limits. These bounds limit
frequency state; the client still materializes the limited query result.
Cancellation or query failure returns no report. No data or schema writes occur.

### Schema Compare

`SchemaComparisonService` compares two `ISchemaCompareTarget` instances or two
already loaded `SchemaSnapshot` instances.

It currently compares:

- Tables
- Columns
- Foreign keys
- Indexes
- Views
- Triggers
- Stored procedure catalog entries

Schema changes are reported as `Added`, `Removed`, or `Changed`. Destructive
target-side removals are flagged with warnings instead of silently becoming
executable SQL.

### Schema Script Rendering

`SchemaScriptRenderer` renders two categories of SQL:

- Deployment preview scripts from a `SchemaDiffReport`
- Snapshot script-out output from a `SchemaSnapshot`

Snapshot script-out supports:

- Whole database scripts
- Selected table, view, index, trigger, or procedure scripts
- Table-related options for indexes, triggers, related views, and related
  procedures

Stored procedure catalog entries are emitted as commented metadata in V1 because
the engine does not yet expose executable procedure DDL.

### Data Compare

`DataComparisonService` compares rows for one table using stable key columns.
If no key columns are supplied, the service uses the table primary key when one
is available.

The report includes:

- Source row count
- Target row count
- Source-only rows
- Target-only rows
- Changed rows
- Preview rows capped by `MaxPreviewRows`
- Changed column names for modified rows

Set `DataCompareOptions.IncludeSyncScript = true` when a synchronization script
is needed. The comparison captures every `INSERT`, `UPDATE`, and `DELETE` while
`MaxPreviewRows` limits only `Rows` and `Summary.PreviewRowCount`. Full difference
totals are always reported, even with a zero-row preview.

`RenderSyncScript` returns the complete captured script for review and guarded
execution. It also accepts fully populated reports produced without capture,
but rejects truncated or unresolved reports rather than emitting partial SQL.
Captured SQL is internal, in-process state and is not included in JSON reports.
A deserialized truncated report must be compared again with `IncludeSyncScript`
enabled before generating SQL.

### Drift Reports

`DriftReportService` combines schema comparison with optional table-level data
comparison. It is used for workflows that need to answer whether a current
database has drifted away from a known baseline.

## Usage

### Compare Schema

```csharp
using CSharpDB.DevOps;

var source = new ClientSchemaCompareTarget(sourceClient, "source");
var target = new ClientSchemaCompareTarget(targetClient, "target");

SchemaDiffReport report = await new SchemaComparisonService()
    .CompareAsync(source, target, ct);

string previewSql = SchemaScriptRenderer.RenderDeployScript(report);
```

### Script A Selected Table

```csharp
using CSharpDB.DevOps;

var target = new ClientSchemaCompareTarget(client, "current");
SchemaSnapshot snapshot = await target.LoadSchemaAsync(ct);

string tableScript = SchemaScriptRenderer.RenderSnapshotScript(
    snapshot,
    new SchemaScriptOptions
    {
        Scope = SchemaScriptScope.UserObjects,
        ObjectKind = SchemaObjectKind.Table,
        ObjectName = "customers",
        IncludeIndexes = true,
        IncludeTriggers = true,
        IncludeRelatedViews = false,
        IncludeRelatedProcedures = false,
    });
```

### Compare Data

```csharp
using CSharpDB.DevOps;

var source = new ClientDataCompareTarget(sourceClient, "source");
var target = new ClientDataCompareTarget(targetClient, "target");
var service = new DataComparisonService();

DataDiffReport report = await service.CompareAsync(
    source,
    target,
    new DataCompareOptions
    {
        TableName = "customers",
        KeyColumns = ["id"],
        MaxPreviewRows = 100,
        IncludeSyncScript = true,
    },
    ct);

string syncPreviewSql = service.RenderSyncScript(report);
```

### Create A Drift Report

```csharp
using CSharpDB.DevOps;

var baselineSchema = new ClientSchemaCompareTarget(baselineClient, "baseline");
var currentSchema = new ClientSchemaCompareTarget(currentClient, "current");
var baselineData = new ClientDataCompareTarget(baselineClient, "baseline");
var currentData = new ClientDataCompareTarget(currentClient, "current");

DriftReport report = await new DriftReportService().CreateAsync(
    baselineSchema,
    currentSchema,
    baselineData,
    currentData,
    new DriftReportOptions
    {
        DataTables =
        [
            new DataCompareOptions
            {
                TableName = "customers",
                KeyColumns = ["id"],
                MaxPreviewRows = 50,
            },
        ],
    },
    ct);
```

## Integration Points

This project is intentionally UI- and transport-neutral.

- `CSharpDB.Cli` uses it for `compare schema`, `compare data`, and `drift`.
- `CSharpDB.Admin` uses it for the Compare / Deploy workspace.
- `CSharpDB.Admin` also uses the snapshot script-out path for selected tables
  and object-level scripts.
- `CSharpDB.Client` exposes `InternalsVisibleTo` for this project so direct
  engine-backed clients can load richer metadata without changing public client
  contracts.

## Safety Model

- Services generate reports and preview SQL only.
- Script execution is owned by the caller.
- Table archive targets are read-only compare inputs.
- Destructive schema changes are commented or warned in preview output.
- Data sync scripts require stable key columns.
- Admin applies generated scripts only after explicit confirmation.

## Performance Notes

- Schema compare is proportional to the number of schema objects.
- Data compare loads source and target table rows into keyed dictionaries, so
  memory use is proportional to compared table size.
- Script capture additionally retains the complete SQL text; it does not retain
  an unlimited row preview or provide bounded-memory comparison.
- Drift reports pay schema compare cost plus the cost of each requested data
  table comparison.
- Table archives are read from disk through the existing import/export archive
  path.

## Current Limits

- No automatic deployment orchestration lives in this project.
- No append or merge target abstraction is exposed for table archives.
- Data compare is table-at-a-time.
- Data sync scripts cover all detected differences in the compared table and
  require review before execution. They do not rewrite complex schema dependencies
  or add transaction/concurrency guarantees.
- Procedure script-out is metadata comments until executable procedure DDL is
  available.

## Tests

Focused coverage lives in `tests/CSharpDB.DevOps.Tests`.

```powershell
dotnet test .\tests\CSharpDB.DevOps.Tests\CSharpDB.DevOps.Tests.csproj -m:1
```

The full repository suite also covers the CLI and Admin consumers:

```powershell
dotnet test .\CSharpDB.slnx -m:1
```
