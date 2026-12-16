# CSharpDB.Client

`CSharpDB.Client` is the authoritative database API for CSharpDB.

It owns the public client contract used to talk to a database, while transport and lower-level implementation details stay behind that boundary.

## Shared gRPC pooling

Rent a client when your application creates and disposes a client for each
operation. The SDK owns the pool; ADO.NET's `Pooling=true` uses this same pool.

```csharp
var options = new CSharpDbClientOptions
{
    Transport = CSharpDbTransport.Grpc,
    Endpoint = "http://localhost:5000",
};
await using var client = await CSharpDbClient.RentAsync(options, maxPoolSize: 32, ct: ct);
var result = await client.ExecuteSqlAsync("SELECT 42", ct);
// Dispose returns the connection to the shared pool.
```

`Create(options)` remains an unpooled factory. Keeping one created client open
already reuses its channel. `RentAsync` adds reuse across separate client
lifetimes and supports both Auto gRPC-Web and Native HTTP/2. Pools isolate
endpoint, mode, credentials, routing, caller-owned HTTP client, and capacity.
The same configuration and capacity allow SDK and ADO.NET to share a pool.

A new physical connection performs `GetInfo`; warm rentals make no validation
RPC. At capacity, rentals wait and honor cancellation. Each rental has fresh
lifetime and transaction ownership: disposed rentals cannot send RPCs, and a
transaction identifier must belong to the rental that created it. Dispose
drains outstanding RPCs and rolls back unfinished transactions under one
five-second cleanup deadline. Failed or canceled RPCs discard the connection;
SQL error responses do not automatically discard it. Commands are never
replayed. An unacknowledged rollback does not prove that the server released
its transaction.

`ClearPoolAsync(endpoint)` retires every configuration for an endpoint;
`ClearAllPoolsAsync()` retires all shared gRPC pools. Idle connections close
immediately, active connections close on return, and waiting rentals can join
a new pool. Families without active rentals expire after two idle minutes,
checked every 30 seconds. Caller-owned `HttpClient` objects remain caller-owned.
API-key authentication still occurs per RPC. Warm rentals do not prove current
server reachability, and remote prepared statement handles are not added.

## Current Direction

- `CSharpDB.Client` is now the real implementation layer for database access.
- `Direct`, `Http`, and `Grpc` are implemented transports today.
- `NamedPipes` is reserved but remains unimplemented.
- The shared pooling/session foundation is retained after the gRPC
  micro-optimization experiment. A custom TCP transport is a separate proposed
  experiment and is not implemented in this checkpoint. See the
  [network experiment closeout](../../tests/CSharpDB.NetworkBenchmarks/CLOSEOUT.md).

## Logical Types, Carriers, and Row Values

Public schema metadata deliberately exposes two type layers.
`ColumnDefinition.Type` is the compact physical carrier (`Integer`, `Real`,
`Decimal`, `Text`, or `Blob`). `DeclaredType` is the logical
`SqlTypeDescriptor`, including length, precision, scale, and fractional-second
facets; `EffectiveType` supplies the safe legacy compatibility view when that
descriptor is absent. Use `EffectiveType.ToSql()` (or a SQL result's
`ColumnTypes`) for the canonical declaration. A rowversion uses `Blob` storage
and is additionally marked by `IsRowVersion`.

Client row values remain transport-oriented: Boolean columns materialize as
`bool`, other integer declarations as `long`, real declarations as `double`,
exact decimal as `decimal`, text-backed declarations as `string`, ordinary
blob-backed declarations as `byte[]`, and SQL bit strings as
`CSharpDB.Client.Models.SqlBitString`. In particular, this layer does not turn
text-backed temporal values into CLR temporal structs or UUID bytes into
`Guid`; consumers that need those CLR conversions can use `CSharpDB.Data`.
HTTP and gRPC carry the same logical descriptor alongside compatible wire
values so the physical payload is not mistaken for the SQL declaration.

The legacy `AddColumnAsync(..., DbType, ...)` convenience API accepts physical
carriers only. Use `ExecuteSqlAsync` or a migration/provider surface for a
logical or faceted declaration. See the
[complete SQL data type reference](https://csharpdb.com/docs/sql-reference.html#data-types).

## Current Transport Model

Create the client with `CSharpDbClientOptions`:

```csharp
var client = CSharpDbClient.Create(new CSharpDbClientOptions
{
    Transport = CSharpDbTransport.Direct,
    DataSource = "csharpdb.db",
    HybridDatabaseOptions = new HybridDatabaseOptions
    {
        PersistenceMode = HybridPersistenceMode.IncrementalDurable,
        HotTableNames = ["users"],
        HotCollectionNames = ["session_cache"]
    },
    DirectDatabaseOptions = new DatabaseOptions()
});
```

The transport can be selected explicitly with `Transport`. If it is omitted, the client infers it from `Endpoint` and otherwise defaults to direct.

Transactions opened by one direct client, including the daemon's database client,
share its cached database and writer coordinator. Each session owns an isolated
transaction and temporary-table scope. Commit, rollback, and rental cleanup finish
the session without closing another session's database or WAL. Conflicting writes
return `TransactionConflict`; commands are not replayed automatically. Releasing
the cached database or starting exclusive maintenance requires all transactions
and their finalization to finish. File and incremental hybrid owners support
overlapping transactions. Snapshot hybrid mode with automatic commit or disposal
persistence requires exclusive session access and returns `Busy` for overlapping
transactions or ordinary commands until the active transaction finishes.

Direct resolution currently accepts:

- `Endpoint` as a file path
- `Endpoint` as `file://...`
- `DataSource`
- `ConnectionString` containing `Data Source=...`
- optional `HybridDatabaseOptions` for the lazy-resident hybrid direct mode
- optional `DirectDatabaseOptions` for direct transport engine/pager tuning

Resolution rules:

- direct is the default when transport cannot be inferred from a network endpoint
- supplied direct inputs must resolve to the same target
- `HybridDatabaseOptions` is supported only for direct transport and is rejected for `Http`, `Grpc`, and `NamedPipes`
- `DirectDatabaseOptions` is supported only for direct transport and is rejected for `Http`, `Grpc`, and `NamedPipes`
- `http://` and `https://` infer `Http` unless `Transport = CSharpDbTransport.Grpc` is set explicitly
- `pipe://` and `npipe://` infer `NamedPipes`
- `Grpc` uses `http://` or `https://` endpoints and talks to `CSharpDB.Daemon`
- `Http` uses `http://` or `https://` endpoints and talks to `CSharpDB.Api`
- `NamedPipes` still validates its endpoint shape and then fails with a not-implemented error
- `HttpClient` is supported for both `Http` and `Grpc`
- `ApiKey` and `ApiKeyHeaderName` are supported for both `Http` and `Grpc`

Use `HybridDatabaseOptions` when the direct client should run with a lazy
resident page cache while persisting committed state back to the resolved file
path. Typical patterns are:
- default `IncrementalDurable` for durable hybrid direct usage with on-demand page warming
- `IncrementalDurable` plus `HotTableNames` / `HotCollectionNames` when selected read-mostly objects should be preloaded into the hybrid cache at open
- `Snapshot` plus `Dispose` when the process wants explicit full-image export behavior on close
- `Snapshot` plus `None` when the process will call `SaveToFileAsync(...)` manually

Hot-set warming is a hybrid-only runtime hint. In v1 it:
- warms SQL table B+trees plus SQL secondary indexes
- warms collection backing tables only
- is supported only for `IncrementalDurable`
- requires the default unbounded pager cache and is rejected for bounded/custom cache setups

Use `DirectDatabaseOptions` when the in-process engine should open with explicit
storage tuning. Typical patterns are:
- `UseDirectLookupOptimizedPreset()` for hot local direct workloads
- `UseDirectColdFileLookupPreset()` for cache-pressured direct file reads
- `UseHybridFileCachePreset()` only for explicit bounded file-cache experiments

Remote transports do not accept either direct-only property because those
settings must be configured on the host process instead.

## Structured query logging

Embedded/direct applications opt in by sharing one validated
`CSharpDbObservabilityOptions` instance between `DatabaseOptions` and the
logger bridge. Keep the bridge alive for the same lifetime as the database or
client so its `DiagnosticListener` subscription remains active:

```csharp
var observability = new CSharpDbObservabilityOptions
{
    Enabled = true,
    DatabaseAlias = "primary",
    Logging = new CSharpDbLoggingOptions
    {
        Enabled = true,
        Queries = true,
        SlowQueries = true,
        SlowQueryThreshold = TimeSpan.FromMilliseconds(500),
        SqlText = SqlTextCaptureMode.None,
    },
};
observability.Validate();

using var loggingBridge = new CSharpDbDiagnosticLoggerBridge(
    loggerFactory,
    observability);

await using var client = CSharpDbClient.Create(new CSharpDbClientOptions
{
    Transport = CSharpDbTransport.Direct,
    ConnectionString = "Data Source=csharpdb.db",
    DirectDatabaseOptions = new DatabaseOptions
    {
        ObservabilityOptions = observability,
    },
});
```

Operational events use logger category `CSharpDB.Operational`; query completion,
slow-query, failure, and cancellation events use `CSharpDB.Query`. The bridge
logs stable event ids/names and safe structured fields from the typed
observability contract. It never attaches raw exceptions or exception messages.
Logger/provider/filter failures are isolated from database execution.
Listener interest is snapshotted before an owned serialization gate is entered,
and buffered callbacks run after that gate is released. HTTP and gRPC host
scopes carry correlation only, so long requests cannot accumulate or evict
completion events from independent inner operations.

SQL text is not captured by default. `Normalized` retains normalized SQL and
`Raw` retains the original statement. Raw mode can expose literals and other
sensitive data and emits the stable startup warning
`CSharpDB.Host.RawSqlCaptureEnabled` (event id `1003`) in supported hosts.
Parameter values and result rows are never captured by built-in query logging.

Example HTTP selection:

```csharp
var client = CSharpDbClient.Create(new CSharpDbClientOptions
{
    Transport = CSharpDbTransport.Http,
    Endpoint = "http://localhost:61818"
});
```

This resolves to the dedicated `CSharpDB.Api` REST host.

Example gRPC selection:

```csharp
var client = CSharpDbClient.Create(new CSharpDbClientOptions
{
    Transport = CSharpDbTransport.Grpc,
    Endpoint = "https://localhost:5001"
});
```

This resolves to the dedicated `CSharpDB.Daemon` gRPC host.

`GrpcMode = CSharpDbGrpcMode.Auto` preserves existing behavior: plain HTTP
uses gRPC-Web over HTTP/1.1 when no `HttpClient` is supplied; HTTPS uses native
gRPC. A supplied `HttpClient` retains its existing handler configuration.

To require native HTTP/2 gRPC explicitly, including on an unencrypted local
HTTP/2-only listener, use:

```csharp
await using var client = CSharpDbClient.Create(new CSharpDbClientOptions
{
    Transport = CSharpDbTransport.Grpc,
    Endpoint = "http://127.0.0.1:5821",
    GrpcMode = CSharpDbGrpcMode.Native
});
```

Native mode requires HTTP/2 and does not fall back to gRPC-Web or HTTP/1.1.
Configure the corresponding daemon listener as shown in its
[transport guide](../CSharpDB.Daemon/README.md#native-http2-grpc).
Reuse this client across operations to reuse the underlying connection.
Custom `HttpClient` instances remain caller-owned and must support HTTP/2
without a gRPC-Web wrapper when used with native mode.

### Experimental persistent command sessions

Set both `GrpcMode = CSharpDbGrpcMode.Native` and
`GrpcCallMode = CSharpDbGrpcCallMode.Streaming` to send SQL, transaction
commands, and `GetInfo` over one persistent bidirectional gRPC call:

```csharp
var options = new CSharpDbClientOptions
{
    Transport = CSharpDbTransport.Grpc,
    Endpoint = "http://127.0.0.1:5821",
    GrpcMode = CSharpDbGrpcMode.Native,
    GrpcCallMode = CSharpDbGrpcCallMode.Streaming
};
await using var client = await CSharpDbClient.RentAsync(options, maxPoolSize: 32);
await client.ExecuteSqlAsync("SELECT 42");
```

The first command negotiates protocol version 1 and SQL/transaction
capabilities. Authentication and routing metadata bind to the stream when
it opens. Each physical stream executes one command at a time; concurrent
calls queue. SDK and ADO.NET share the existing pool for matching options,
including call mode. `Unary` remains the default and uses a separate pool
family. Other APIs continue using their existing unary RPCs.

Peers can also negotiate `result-schema-ref-v1`. Each stream retains one
private result schema and sends a schema reference when the next query's
actual metadata matches it. A changed schema sends full metadata again;
non-query results, errors, and other commands clear the cached schema.
Older peers continue sending full metadata. Public result metadata remains
independent across calls and rentals. An invalid schema reference closes
the stream without replaying the command.

The client maps each negotiated schema definition once and privately caches
that mapping. Referenced results use the captured mapping directly, with
fresh arrays, column objects, and declared-type objects for every result.

The independent `single-int64-result-v1` capability encodes a successful
one-row, one-column `Int64` result without nested protobuf row objects.
Selection uses the actual result shape and carrier; declared SQL types and
public result collections are preserved. Nulls, other carriers, and other
result shapes use the existing encoding. Peers negotiate this capability
before use, and unary RPCs continue using the existing encoding.

Returning a rental rolls back its unfinished transactions before reuse.
Disconnecting a stream also triggers server rollback of its remaining
transactions, with a five-second cleanup deadline. Cancellation during an
active exchange closes the stream; a canceled queue waiter sends nothing.
Failed rentals are discarded. Commands are never automatically replayed,
and a lost commit response has an unknown outcome until the application
checks the data. An older server without `CommandSession` fails explicitly.

This prototype has no pipelining, batching, remote prepared handles, or
session-wide temporary tables outside transaction sessions. Benchmark it
against unary mode for your workload before enabling it; see the
[fixed socket experiment](../../tests/CSharpDB.NetworkBenchmarks/README.md#persistent-command-session-experiment).

When the remote host is configured with API-key mode, set `ApiKey` once on the
client options. The HTTP transport sends it as a request header, and the gRPC
transport sends it as call metadata.

```csharp
var client = CSharpDbClient.Create(new CSharpDbClientOptions
{
    Transport = CSharpDbTransport.Grpc,
    Endpoint = "https://db-host:5821",
    ApiKey = "replace-with-a-secret",
    ApiKeyHeaderName = "X-CSharpDB-Api-Key"
});
```

API-key mode is shared-secret authentication only. It does not provide JWT,
RBAC, mTLS, or TLS termination.

## Capture a complete query result

Use `ICSharpDbQueryCaptureClient` to capture the column names and typed rows from
one read query. Given an `ICSharpDbClient client` and a cancellation token `ct`:

```csharp
var capture = QueryCapture.Require(client);
var result = await capture.CaptureQueryAsync("SELECT 1 AS id, 'open' AS status", ct);
string[] columns = result.Columns;
IReadOnlyList<object?[]> rows = result.Rows;
```

A single SELECT, read-only CTE, or compound SELECT executes once. The execution
host enforces both limits, 100,000 rows and 64 MiB of typed payload, including
column names. A successful call returns the complete result. Callers replacing
a snapshot should assign the new result only after the call succeeds.

Direct capture reads a forward-only cursor. Remote capture uses
`POST /api/sql/capture` over HTTP or the server-streaming `CaptureQuery` gRPC
method with the connection's existing credentials and route. The host completes
the bounded capture before sending typed data in chunks of up to 64 KiB.
Handle `NotSupportedException` for clients or older servers without capture
support.

## Runtime diagnostics capability

Runtime diagnostics are additive: `ICSharpDbClient` is unchanged, and callers
discover `ICSharpDbObservabilityClient` when the selected client supports it.
The built-in direct, HTTP, gRPC, sharded, and routed clients implement the
capability.

```csharp
if (client is ICSharpDbObservabilityClient diagnostics)
{
    var runtime = await diagnostics.GetRuntimeDiagnosticsAsync(ct);
    var recent = await diagnostics.GetRecentQueriesAsync(100, ct);
}
```

The optional surface provides runtime summary, capped active and recent query
collections, bounded automatic plan diagnostics, capped sessions, and a
separate query-detail lookup. It never opens a database merely to answer a
diagnostics request and never replays SQL. Custom clients and older remote
hosts remain compatible: capability discovery is false for an object that does
not implement the interface, while built-in remote transports translate an
unsupported endpoint into `CSharpDbObservabilityNotSupportedException` instead
of returning invented data. HTTP 401/403 and gRPC unauthenticated/permission-
denied responses from diagnostics endpoints become
`CSharpDbObservabilityAccessDeniedException`. Both exceptions use fixed safe
messages and discard server-controlled response details. Ordinary client
operations retain their existing transport error behavior.

Sharded snapshots contain a coordinator aggregate plus bounded per-shard
children. The aggregate collections are capped, while each reachable shard
retains its own instance id, counter epoch, and availability. Physical shard
counters are not summed into the coordinator because their lifetimes and
epochs may differ. A routed client delegates to its selected physical shard.

Ordinary runtime, active-query, recent-query, plan, and session responses never
contain SQL text, parameter or row values, credentials, connection strings, or
file paths. Captured SQL is available only through the separate query-detail
method and only when capture permits it and, for remote calls, the host also
authorizes it.

Cancellation tokens are forwarded through direct and remote diagnostics calls,
but cancellation is cooperative. Parsing, planning, and synchronous fast paths
may finish before observing cancellation. This visibility surface does not
provide query or session termination.

## Direct Client Lifecycle

Keep a direct embedded `ICSharpDbClient` alive for the lifetime of the owning
service or unit of work. Ordinary direct operations already use its retained
engine handle. Client-managed transactions can now temporarily take exclusive
ownership of that same non-hybrid handle and return it to the client after
commit or rollback. Both handoff boundaries perform a logical-session reset so
temporary tables and other session-local state do not leak between ordinary and
transactional work.

Reuse is deliberately conditional. A failed transaction, overlapping
client-managed transactions, or a competing ordinary handle makes the detached
handle ineligible for reuse and restores a physical disposal/open boundary.
Hybrid direct databases also retain physical boundaries so configured
persistence triggers, including snapshot export on dispose, continue to run.
Overlapping transaction completions claim their sessions under the client
coordination lock, but commit/rollback and physical disposal run independently;
only the short ownership/adoption transition is serialized.
The HTTP and gRPC clients inherit the lifecycle policy of their host; this
embedded handle reuse is an optimization of the direct transport.

This does not turn lower layers into implicit pools. Each
`Database.OpenAsync(...)` call and each
`IStorageEngineFactory.OpenAsync(...)` call still creates a physical engine or
storage graph whose owner must dispose it. Applications using those APIs
directly should retain one long-lived instance when practical rather than
repeatedly open and close the same file.

## API-Level Sharding

`CSharpDB.Client` can route requests across multiple ordinary CSharpDB database
files with `CSharpDbShardedClient`. Sharding is an API/daemon feature: each
shard is still a standalone database file with its own WAL and commit path.

V1 uses an explicit route context instead of SQL inference. For an e-commerce
order-history workload, the route key could be the order month (`yyyy-MM`):

```csharp
CSharpDbClientOptions masterOptions = new()
{
    ConnectionString = "Data Source=master.db",
};

await CSharpDbShardedClient.SeedMasterCatalogAsync(masterOptions, new CSharpDbShardingOptions
{
    Keyspace = "orders_by_month",
    MapVersion = 1,
    VirtualBucketCount = 4096,
    Shards =
    [
        new CSharpDbShardDefinition { ShardId = "s0", DataSource = "orders-s0.db" },
        new CSharpDbShardDefinition { ShardId = "s1", DataSource = "orders-s1.db" },
    ],
    BucketRanges =
    [
        new CSharpDbShardBucketRange { StartBucketInclusive = 0, EndBucketExclusive = 2048, ShardId = "s0" },
        new CSharpDbShardBucketRange { StartBucketInclusive = 2048, EndBucketExclusive = 4096, ShardId = "s1" },
    ],
});

await using CSharpDbShardedClient sharded =
    await CSharpDbShardedClient.TryCreateFromMasterCatalogAsync(masterOptions)
    ?? throw new InvalidOperationException("master.db is not sharded.");

ICSharpDbClient juneOrders = sharded.ForRoute(new CSharpDbRouteContext
{
    Keyspace = "orders_by_month",
    Key = "2026-06",
});

await juneOrders.ExecuteSqlAsync("""
    SELECT order_number, order_date, amount
    FROM orders
    WHERE order_month = '2026-06'
    ORDER BY order_date DESC
    LIMIT 25 OFFSET 0;
    """);
```

### New Sharded Setup Versus Existing Databases

`SeedMasterCatalogAsync(...)` creates sharding metadata. It does not split an
existing monolithic database. Use it when you are creating a new sharded setup
or when an external migration has already copied data into the shard DBs.

For a large existing unsharded DB, the data must be split first: choose a route
key, create shard DBs, copy schema, backfill rows/documents into the correct
shards, verify counts and checksums, fence writes for cutover, copy the final
delta, and only then seed the master catalog.

Shard definitions can include Phase 6 replica metadata:

```csharp
new CSharpDbShardDefinition
{
    ShardId = "s1-replica",
    DataSource = "orders-s1-replica.db",
    Role = CSharpDbShardRoles.Replica,
    PrimaryShardId = "s1",
    PromotionEligible = true,
    ReplicationLagBytes = 256,
    LastReplicatedUtc = DateTimeOffset.UtcNow,
}
```

This first Phase 6 slice is metadata-only. Map snapshots and shard status expose
role, primary shard, promotion eligibility, and operator-reported lag. Bucket
ranges and exact route-key pins must still reference primary shards. CSharpDB
does not copy data to replicas, promote replicas, or reroute traffic based on
health in this slice.

Remote clients pass the same route through headers/metadata by setting
`CSharpDbClientOptions.RouteContext`. REST uses `X-CSharpDB-Keyspace` and
`X-CSharpDB-Shard-Key`; gRPC sends the same names as lowercase metadata.

The route key gets the request to the right database file. Queries should still
filter on the route-key column because several route keys can share one physical
shard. If a view spans multiple months, the caller explicitly runs multiple
routed requests and combines the results.

For paged history that crosses route keys, fill the page in application code:
query the newest route first, append its rows, then continue to older route keys
until the requested page size is satisfied. For later pages, skip whole routes by
count before applying a route-local `OFFSET`.

Other application patterns are valid when the UI has a bounded route window. A
recent-orders view can query the current and previous month, merge by
`order_date DESC, id DESC`, and take the requested page size even if that reads a
few extra rows. A date-range filter can compute the month route keys in the
range, query each with the same date predicate, and merge/limit the result. An
infinite-scroll API can avoid global counts by returning a continuation token
that records the remaining route keys and per-route cursor state.

Phase 2 adds an explicit shard-admin surface for topology and operational views:

```csharp
await using ICSharpDbShardAdminClient shardAdmin =
    CSharpDbClient.CreateShardAdmin(new CSharpDbClientOptions
    {
        Transport = CSharpDbTransport.Grpc,
        Endpoint = "https://db-host:5821",
    });

CSharpDbShardMapSnapshot map = await shardAdmin.GetShardMapAsync();
CSharpDbShardResolution preview = await shardAdmin.ResolveRouteAsync(new CSharpDbRouteContext
{
    Keyspace = "orders_by_month",
    Key = "2026-06",
});
IReadOnlyList<CSharpDbShardStatus> status = await shardAdmin.GetShardStatusAsync();
```

The shard-admin surface is separate from normal `ICSharpDbClient` data
operations. It exposes the map snapshot, route simulation, per-shard health, and
explicit execute-on-all-shards SQL for schema setup. It does not add automatic
cross-shard query planning.

For diagnostics and Admin read screens, use the read-only fan-out helper:

```csharp
IReadOnlyList<CSharpDbShardSqlExecutionResult> counts =
    await shardAdmin.ExecuteReadOnlySqlOnAllShardsAsync(
        "SELECT COUNT(*) FROM orders;");
```

`ExecuteReadOnlySqlOnAllShardsAsync(...)` validates the SQL before fan-out and
rejects DDL/DML statements. Results stay grouped by shard so callers can show
which shard produced each row set or error. Use
`ExecuteSqlOnAllShardsAsync(...)` only for explicit operator actions such as
schema setup.

The fan-out coordinator and per-shard attempt hierarchy is local to the
sharded client. A remote shard host records its physical query as a separate
runtime root correlated through the W3C trace; operation ids are not propagated
over the Phase 1 wire contract. Treat aggregate and remote physical events as
separate views rather than summing both.

Operator-managed catalog support stores the active shard map in a CSharpDB
master catalog database. Hosts open only the normal master database and call
`TryCreateFromMasterCatalogAsync(...)`; when the opened DB contains an active
shard map, the sharded client loads that map from the master catalog.
Catalog updates are validated and persisted as pending map changes; they do not
mutate the live router in-process.

```csharp
CSharpDbClientOptions masterOptions = new()
{
    ConnectionString = "Data Source=master.db",
};

CSharpDbShardedClient? shardAdmin =
    await CSharpDbShardedClient.TryCreateFromMasterCatalogAsync(masterOptions);
if (shardAdmin is null)
{
    // master.db is currently unsharded.
    return;
}

CSharpDbShardCatalogState catalog = await shardAdmin.GetShardCatalogAsync();

CSharpDbShardCatalogValidationResult validation =
    await shardAdmin.ValidateShardCatalogUpdateAsync(new CSharpDbShardCatalogUpdateRequest
    {
        Options = proposedOptions,
        ExpectedCurrentMapVersion = catalog.ActiveMap.MapVersion,
    });

CSharpDbShardCatalogApplyResult applied =
    await shardAdmin.ApplyShardCatalogUpdateAsync(new CSharpDbShardCatalogUpdateRequest
    {
        Options = proposedOptions,
        ExpectedCurrentMapVersion = catalog.ActiveMap.MapVersion,
        AllowMetadataOnlyOwnershipChange = true,
        Operator = "ops",
        Comment = "data was moved by migration job 2026-06-01",
    });
```

`ApplyShardCatalogUpdateAsync(...)` returns `RequiresRestart = true` when it
writes the master catalog. Recreate the sharded client or restart the daemon to
activate the new map. Bucket ownership or exact-key pin changes are rejected
unless the operator explicitly acknowledges the metadata-only change.

Phase 4 starts controlled resharding with exact route-key migration. The
operator supplies a manifest that names the route-owned tables and collections;
the client fences writes for that route key, copies matching rows/documents to
the destination shard, verifies counts and checksums, then writes a pending
exact-key pin to the catalog.

```csharp
CSharpDbShardMigrationResult migrated =
    await shardAdmin.MigrateExactRouteKeyAsync(new CSharpDbShardExactKeyMigrationRequest
    {
        Keyspace = "orders_by_month",
        RouteKey = "2026-05",
        DestinationShardId = "archive-1",
        ExpectedCurrentMapVersion = catalog.ActiveMap.MapVersion,
        Operator = "ops",
        Manifest = new CSharpDbShardMigrationManifest
        {
            Tables =
            [
                new CSharpDbShardMigrationTableManifest
                {
                    TableName = "orders",
                    RouteKeyColumn = "order_month",
                    PrimaryKeyColumn = "id",
                },
            ],
            Collections =
            [
                new CSharpDbShardMigrationCollectionManifest
                {
                    CollectionName = "order_documents",
                    RouteKeyPropertyName = "orderMonth",
                },
            ],
        },
    });
```

Exact-key migration requires writable catalog mode. A successful migration
returns `Status = "PendingActivation"` and `RequiresRestart = true`; the active
router is not changed until the sharded client is recreated. If shard-directory
entries point at the moved route key, the pending catalog map updates those
entries to the destination shard and pending map version. Writable catalog mode
also records migration history that can be queried later:

```csharp
IReadOnlyList<CSharpDbShardMigrationHistoryEntry> history =
    await shardAdmin.GetShardMigrationHistoryAsync();
```

Failed, verification-failed, and catalog-apply-failed movement outcomes set
`RequiresOperatorRecovery = true` and include a `RecoveryAction` message. Use
those fields to separate a simple rejected request from a recoverable partial
movement state that needs cleanup, retry, or metadata-only confirmation.

Bucket-range movement uses the same manifest shape but moves all unpinned route
keys whose SHA-256 bucket falls inside the requested range:

```csharp
CSharpDbShardMigrationResult movedBuckets =
    await shardAdmin.MigrateBucketRangeAsync(new CSharpDbShardBucketRangeMigrationRequest
    {
        Keyspace = "orders_by_month",
        SourceShardId = "hot-1",
        DestinationShardId = "archive-1",
        StartBucketInclusive = 1024,
        EndBucketExclusive = 1536,
        ExpectedCurrentMapVersion = catalog.ActiveMap.MapVersion,
        Operator = "ops",
        Manifest = manifest,
    });
```

Bucket-range movement requires the requested buckets to be wholly owned by the
source shard. Exact route-key pins are left in place and are not moved by bucket
ownership changes. A successful move writes a pending bucket map and still
requires recreating the sharded client or restarting the daemon.

The controlled movement APIs do not infer ownership from arbitrary SQL
predicates.

V1 intentionally supports single-shard operations only. Cross-shard joins,
cross-shard transactions, automatic resharding, replication, and failover remain
out of scope. Changing bucket ownership requires an operator-controlled data
migration before the map is changed.

## Supported Surface

The current `ICSharpDbClient` includes:

- database info and data source metadata
- tables, schemas, row counts, browse, and primary-key lookup
- row insert, update, and delete
- table and column DDL
- indexes, views, and triggers
- saved queries
- procedures and procedure execution
- SQL execution with multi-statement splitting
- client-managed transaction sessions
- document collections
- maintenance: checkpoint, backup/restore, reindex, vacuum, and foreign-key retrofit migration
- storage diagnostics

## Foreign-Key Retrofit Migration

Older databases do not automatically gain foreign-key metadata just because they are opened on a newer engine. Use `MigrateForeignKeysAsync(...)` when you want to validate and then persist FK metadata onto existing tables:

```csharp
using CSharpDB.Client;
using CSharpDB.Client.Models;

await using var client = CSharpDbClient.Create(new CSharpDbClientOptions
{
    DataSource = "mydata.db"
});

var spec = new[]
{
    new ForeignKeyMigrationConstraintSpec
    {
        TableName = "orders",
        ColumnName = "customer_id",
        ReferencedTableName = "customers",
        ReferencedColumnName = "id",
        OnDelete = ForeignKeyOnDeleteAction.Cascade,
    },
};

var preview = await client.MigrateForeignKeysAsync(new ForeignKeyMigrationRequest
{
    ValidateOnly = true,
    ViolationSampleLimit = 100,
    Constraints = spec,
});

if (preview.Succeeded)
{
    await client.MigrateForeignKeysAsync(new ForeignKeyMigrationRequest
    {
        BackupDestinationPath = "pre-fk.backup.db",
        Constraints = spec,
    });
}
```

The same request/response contract flows through the direct, HTTP, and gRPC transports.

## Implementation Notes

- The direct client depends on `CSharpDB.Engine`, `CSharpDB.ImportExport`, `CSharpDB.Sql`, and `CSharpDB.Storage.Diagnostics`.
- `CSharpDB.Client` does not reference `CSharpDB.Data`.
- The HTTP transport runs against `CSharpDB.Api` and now covers the same public `ICSharpDbClient` surface as the direct client.
- The gRPC transport uses generated protobuf RPC methods, not a generic JSON tunnel.
- Dynamic values such as row cells, procedure args, and collection documents are carried through a recursive protobuf value contract that preserves blobs and nested objects.
- The direct transport talks to the engine in-process, the HTTP transport uses JSON endpoints, and the gRPC transport uses the dedicated daemon host.
- Internal tables such as `__procedures`, `__saved_queries`, and collection backing tables are hidden from normal table listing.

## Dependency Injection

```csharp
services.AddCSharpDbClient(new CSharpDbClientOptions
{
    DataSource = "csharpdb.db"
});
```

or

```csharp
services.AddCSharpDbClient(sp => new CSharpDbClientOptions
{
    ConnectionString = "Data Source=csharpdb.db"
});
```

## Design Rule

New database-facing functionality should be added here first.

Host-specific concerns should not create a second authoritative API beside `CSharpDB.Client`.
