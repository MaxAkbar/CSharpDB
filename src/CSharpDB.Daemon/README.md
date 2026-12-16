# CSharpDB.Daemon

`CSharpDB.Daemon` is the preferred combined remote host for CSharpDB.

It exposes the `CSharpDB.Client` contract over gRPC and the existing REST/HTTP
surface under `/api` from one long-running process. Both transports use the same
warm daemon-hosted `ICSharpDbClient` instance.

The daemon also hosts [Jobs & Scheduling](https://csharpdb.com/docs/jobs-and-scheduling.html) for its
single non-sharded database. Activate scheduling explicitly through Studio or
`ICSharpDbJobsClient`; copied database catalogs do not activate a new host.

## What This Process Is Designed For

`CSharpDB.Daemon` is designed as a long-running service process for systems that
want to keep one CSharpDB database available to multiple clients through a
stable remote endpoint.

Current design assumptions:

- one daemon process manages one database file
- clients talk to it through `CSharpDB.Client` with `Transport = Grpc` or
  `Transport = Http`
- the daemon is best suited for trusted internal networks, local development, or
  service-to-service communication
- the daemon is a thin transport host over `ICSharpDbClient`, not a separate
  database engine

This makes it a good fit for:

- backend services that should not open the database file directly
- local tools that need a reusable database process
- REST tooling and gRPC clients that should share one warm database instance
- test environments that want a stable remote-style endpoint
- future service-daemon work without adding a second database host process

It is not yet designed as:

- a multi-tenant database server
- a public internet-facing database endpoint
- a multi-database host in one process
- a hardened public production service with role-based authorization or built-in
  TLS termination

## Current Runtime Model

Today the daemon does the following:

1. starts an ASP.NET Core host
2. registers a direct `ICSharpDbClient` from configuration
3. starts listening while a background initializer opens and validates the
   configured database, publishing cached readiness throughout recovery
4. exposes REST routes under `/api`, including `/api/info`
5. exposes explicit generated gRPC methods under
   `/csharpdb.rpc.CSharpDbRpc/*` such as
   `/csharpdb.rpc.CSharpDbRpc/GetInfo` and
   `/csharpdb.rpc.CSharpDbRpc/ExecuteSql`

By default the daemon now opens the configured database in lazy-resident hybrid
incremental-durable mode, enables concurrent auto-commit `INSERT` execution on
the host, and applies the write-optimized storage preset. The backing file is
still the single source of durable state; hybrid mode just keeps touched pages
resident in memory inside the daemon process.

The transport contract is implemented in:

- [`src/CSharpDB.Client/Protos/csharpdb_rpc.proto`](../CSharpDB.Client/Protos/csharpdb_rpc.proto)
- [`src/CSharpDB.Client/Internal/GrpcTransportClient.cs`](../CSharpDB.Client/Internal/GrpcTransportClient.cs)
- [`src/CSharpDB.Daemon/Grpc/CSharpDbRpcService.cs`](./Grpc/CSharpDbRpcService.cs)

The contract is now method-based and strongly typed:

- each `ICSharpDbClient` operation maps to an explicit RPC
- complex models use protobuf messages
- dynamic row/document/argument values use a recursive protobuf value shape instead of JSON payload strings
- maintenance operations such as backup/restore, reindex, vacuum, and foreign-key retrofit migration are first-class RPCs rather than a generic tunnel

## Protocol Model

`CSharpDB.Daemon` now hosts both remote protocols by default:

- REST/HTTP routes are available under `/api`
- gRPC routes are available under `/csharpdb.rpc.CSharpDbRpc/*`
- both transports share the same daemon-hosted database client and cache

The standalone [`CSharpDB.Api`](../CSharpDB.Api/README.md) host remains
supported for existing REST-only deployments. Use the daemon when REST and gRPC
clients should share one warm database instance.

## Transport Guidance

Use transports as follows:

- `Direct`: fastest overall when the caller can open the database locally in the same process space; this bypasses the daemon entirely
- `Grpc`: recommended remote transport and the fastest supported network transport in the current codebase
- `Http`: use the daemon for REST/JSON routes that should share the daemon database instance, or use [`CSharpDB.Api`](../CSharpDB.Api/README.md) for standalone REST-only hosting
- `NamedPipes`: reserved in transport enums and parsers, but not implemented end to end today

When `Transport = Grpc` connects to a plain `http://` daemon endpoint,
`CSharpDB.Client` uses gRPC-Web compatibility so gRPC and REST can share the
default HTTP service URL. HTTPS endpoints and custom gRPC test clients can still
use native gRPC.

### Native HTTP/2 gRPC

The SDK supports `GrpcMode = CSharpDbGrpcMode.Native`, and ADO.NET accepts
`Grpc Mode=Native`. Both require HTTP/2 instead of selecting the default
plain-HTTP gRPC-Web compatibility path. Existing clients remain on `Auto`.

For a local experiment, configure two loopback listeners in the daemon's
`appsettings.json` using Kestrel's standard endpoint configuration:

```json
{
  "Kestrel": {
    "Endpoints": {
      "Compatibility": {
        "Url": "http://127.0.0.1:5820",
        "Protocols": "Http1"
      },
      "NativeGrpc": {
        "Url": "http://127.0.0.1:5821",
        "Protocols": "Http2"
      }
    }
  }
}
```

Merge this section with the existing configuration. REST and gRPC-Web clients
use port `5820`; native gRPC clients use port `5821`. An unencrypted native
gRPC listener must be HTTP/2-only. Remote deployments should use a trusted
HTTPS listener supporting HTTP/2; native mode also works with HTTPS and
retains certificate validation.

The socket experiment is in
[`tests/CSharpDB.NetworkBenchmarks`](../../tests/CSharpDB.NetworkBenchmarks/README.md).
It uses the actual daemon with dynamically assigned loopback ports and the
same SQL messages and database execution path in both arms.

The daemon also exposes experimental `CommandSession` protocol version 1
over native HTTP/2: a capability handshake followed by ordered SQL and
transaction commands on one bidirectional stream. Clients opt in with
`GrpcCallMode = CSharpDbGrpcCallMode.Streaming` or ADO.NET
`Grpc Call Mode=Streaming`, together with explicit native mode. Existing
unary RPCs remain available. Each session permits one command in flight,
binds API-key/routing metadata at opening, and owns its transaction IDs.
When it ends, unfinished transactions receive best-effort rollback with a
five-second deadline. Cleanup failures are logged. No command is replayed
after disconnect. See the [SDK session guide](../CSharpDB.Client/README.md#experimental-persistent-command-sessions).

For remote access to a daemon on another machine, use `Grpc` or `Http` with a
normal base address such as:

```text
http://db-host:5820
https://db-host:5821
```

This is standard TCP networking through ASP.NET Core/Kestrel. It is the
supported cross-server path. Named pipes are not the current answer for
cross-server deployment here.

For best remote performance:

- keep `ICSharpDbClient` instances alive instead of reconnecting per operation
- reuse the same gRPC channel/client for many requests
- prefer `Direct` only when you do not need process or machine isolation

## Requirements

- .NET SDK 11.0 or newer to build from source
- no .NET SDK requirement when using the self-contained release archives
- a filesystem location where the daemon can create and update:
  - `*.db`
  - `*.wal`
- an HTTP/2-capable path between client and daemon when using native gRPC

For local development, plain `http://localhost:...` is enough.

For remote deployment, enable API-key mode and still prefer TLS termination and
network controls in front of the daemon.

## Configuration

The daemon reads the database path plus a small daemon-only host database
section:

- `ConnectionStrings:CSharpDB`
- `CSharpDB:Daemon:EnableRestApi`
- `CSharpDB:Daemon:Security:Mode`
- `CSharpDB:Daemon:Security:ApiKey`
- `CSharpDB:Daemon:Security:ApiKeyHeaderName`
- `CSharpDB:Daemon:Security:AllowInsecureRemoteDiagnostics`
- `CSharpDB:Daemon:Security:AllowSensitiveQueryDetailAccess`
- `CSharpDB:Observability:Enabled`
- `CSharpDB:Observability:OpenTelemetry:Enabled`
- `CSharpDB:Observability:OpenTelemetry:SamplingRatio`
- `CSharpDB:Observability:OpenTelemetry:Resource:*`
- `CSharpDB:Observability:OpenTelemetry:Otlp:Enabled`
- `CSharpDB:Observability:OpenTelemetry:Console:Enabled`
- `CSharpDB:Observability:Prometheus:Enabled`
- `CSharpDB:Observability:Prometheus:Path`
- `CSharpDB:Observability:Prometheus:AllowInsecureRemoteAccess`
- `CSharpDB:Observability:Health:Enabled`
- `CSharpDB:Observability:Health:LivenessPath`
- `CSharpDB:Observability:Health:ReadinessPath`
- `CSharpDB:Observability:Health:ReadinessTimeout`
- `CSharpDB:HostDatabase:OpenMode`
- `CSharpDB:HostDatabase:ImplicitInsertExecutionMode`
- `CSharpDB:HostDatabase:UseWriteOptimizedPreset`
- `CSharpDB:HostDatabase:HotTableNames`
- `CSharpDB:HostDatabase:HotCollectionNames`
- standard ASP.NET Core host settings such as `ASPNETCORE_URLS`
- standard ASP.NET Core environment selection such as
  `ASPNETCORE_ENVIRONMENT`

Default [`appsettings.json`](./appsettings.json):

```json
{
  "ConnectionStrings": {
    "CSharpDB": "Data Source=csharpdb.db"
  },
  "CSharpDB": {
    "Daemon": {
      "EnableRestApi": true,
      "Security": {
        "Mode": "None",
        "ApiKeyHeaderName": "X-CSharpDB-Api-Key"
      }
    },
    "Observability": {
      "Enabled": false,
      "OpenTelemetry": {
        "Enabled": false,
        "SamplingRatio": 1.0,
        "Resource": {
          "ServiceName": "CSharpDB.Daemon",
          "ServiceNamespace": "CSharpDB"
        },
        "Otlp": {
          "Enabled": false
        },
        "Console": {
          "Enabled": false
        }
      },
      "Prometheus": {
        "Enabled": false,
        "Path": "/metrics",
        "AllowInsecureRemoteAccess": false
      },
      "Health": {
        "Enabled": true,
        "LivenessPath": "/health/live",
        "ReadinessPath": "/health/ready",
        "ReadinessTimeout": "00:00:02"
      }
    },
    "HostDatabase": {
      "OpenMode": "HybridIncrementalDurable",
      "ImplicitInsertExecutionMode": "ConcurrentWriteTransactions",
      "UseWriteOptimizedPreset": true,
      "HotTableNames": [],
      "HotCollectionNames": []
    }
  }
}
```

If no connection string is provided, the daemon falls back to:

```text
Data Source=csharpdb.db
```

Current daemon defaults:

- `EnableRestApi = true`
- `Security:Mode = None`
- `Security:ApiKeyHeaderName = X-CSharpDB-Api-Key`
- `Security:AllowInsecureRemoteDiagnostics = false`
- `Security:AllowSensitiveQueryDetailAccess = false`
- OpenTelemetry, OTLP, console, and Prometheus export are disabled
- `Prometheus:Path = /metrics`
- `Prometheus:AllowInsecureRemoteAccess = false`
- `Health:Enabled = true`
- `Health:LivenessPath = /health/live`
- `Health:ReadinessPath = /health/ready`
- `Health:ReadinessTimeout = 00:00:02`
- `OpenMode = HybridIncrementalDurable`
- `ImplicitInsertExecutionMode = ConcurrentWriteTransactions`
- `UseWriteOptimizedPreset = true`
- `HotTableNames = []`
- `HotCollectionNames = []`

Useful overrides:

```powershell
$env:ConnectionStrings__CSharpDB = "Data Source=C:\\data\\app.db"
$env:CSharpDB__Daemon__EnableRestApi = "false"
$env:CSharpDB__Daemon__Security__Mode = "ApiKey"
$env:CSharpDB__Daemon__Security__ApiKey = "replace-with-a-secret"
$env:CSharpDB__Observability__Enabled = "true"
$env:CSharpDB__Observability__Prometheus__Enabled = "true"
$env:CSharpDB__Observability__Health__ReadinessTimeout = "00:00:02"
$env:CSharpDB__HostDatabase__OpenMode = "Direct"
$env:CSharpDB__HostDatabase__ImplicitInsertExecutionMode = "Serialized"
$env:CSharpDB__HostDatabase__HotTableNames__0 = "users"
$env:CSharpDB__HostDatabase__HotCollectionNames__0 = "session_cache"
$env:ASPNETCORE_URLS = "http://0.0.0.0:5820"
```

Linux/macOS shell:

```bash
export ConnectionStrings__CSharpDB="Data Source=/var/lib/csharpdb/app.db"
export CSharpDB__Daemon__EnableRestApi="false"
export CSharpDB__Daemon__Security__Mode="ApiKey"
export CSharpDB__Daemon__Security__ApiKey="replace-with-a-secret"
export CSharpDB__Observability__Enabled="true"
export CSharpDB__Observability__Prometheus__Enabled="true"
export CSharpDB__Observability__Health__ReadinessTimeout="00:00:02"
export CSharpDB__HostDatabase__OpenMode="Direct"
export CSharpDB__HostDatabase__ImplicitInsertExecutionMode="Serialized"
export CSharpDB__HostDatabase__HotTableNames__0="users"
export CSharpDB__HostDatabase__HotCollectionNames__0="session_cache"
export ASPNETCORE_URLS="http://0.0.0.0:5820"
```

`OpenMode=HybridIncrementalDurable` is the default and recommended daemon
shape. Use `Direct` only when you want the host to open the backing file
without the lazy-resident hybrid cache. `HotTableNames` and
`HotCollectionNames` are optional hybrid-only preload hints. Set
`CSharpDB:Daemon:EnableRestApi=false` only when the daemon should expose gRPC
without the REST `/api` surface. Prometheus remains independently available
when enabled; it does not require the REST surface. The HTTP liveness/readiness
routes and standard gRPC health service also remain available when REST is
disabled. Setting `CSharpDB:Observability:Health:Enabled=false` removes both
HTTP health routes and the standard gRPC Health service. In that mode `Check`
and `Watch` have no routable anonymous target, while ordinary gRPC RPCs retain
their configured authentication policy.

### API-Level Sharding

The daemon treats `ConnectionStrings:CSharpDB` as the master database. If that
opened database contains an active shard map in the master catalog tables, the
daemon hosts the mapped shard files and routes each request by route context. If
the master database has no active shard map, the daemon opens normally as a
single unsharded database. REST clients send `X-CSharpDB-Keyspace` and
`X-CSharpDB-Shard-Key`; gRPC clients set
`CSharpDbClientOptions.RouteContext`, which is sent as metadata.

For an e-commerce order-history workload, use a route key such as the order
month (`yyyy-MM`). Recent orders can query the current month route, while older
history is loaded by sending the selected month route.

All shard files use the daemon host database open-mode and storage tuning
settings. V1 requires route context for single-shard operations and does not
perform cross-shard SQL, cross-shard transactions, replication, failover, or
automatic data movement when bucket ownership changes.

Replica metadata is informational in this slice. `Role = "Replica"` shards can
name their `PrimaryShardId`, promotion eligibility, and operator-reported lag.
Shard map snapshots and status responses expose those fields, but bucket ranges
and exact route-key pins must still point to primary shards. The daemon does not
copy data to replicas, promote replicas, or reroute traffic based on health yet.

Routing does not replace row filtering. Queries should still include the route
column, such as `WHERE order_month = '2026-06'`, because multiple route keys can
share one shard.

At startup, the daemon reads the active map from the opened master database.
Operator catalog updates validate a proposed map and write it back to that same
master database as a pending map. The live daemon does not silently change
routing. Restart the daemon after a successful apply to activate the new map.

Catalog update endpoints:

- REST: `/api/sharding/catalog`, `/api/sharding/catalog/validate`, and
  `/api/sharding/catalog/apply`
- gRPC: `GetShardCatalog`, `ValidateShardCatalogUpdate`, and
  `ApplyShardCatalogUpdate`

Controlled resharding supports exact route-key migration and bucket-range
movement. Operators call `POST /api/sharding/migrations/exact-route-key` or
gRPC `MigrateExactRouteKey` for one route key, and
`POST /api/sharding/migrations/bucket-range` or gRPC `MigrateBucketRange` for a
virtual-bucket interval. Both paths use a manifest that names route-owned tables
and collections. The daemon fences affected writes, copies matching manifest
data to the destination shard, verifies counts and checksums, and then writes a
pending exact-key pin or bucket map to the catalog. Restart the daemon after a
successful migration to activate the new route map. Automatic SQL ownership
inference is not part of this slice.

Bucket-range movement requires the requested buckets to be wholly owned by the
source shard. Exact route-key pins are left in place and are not moved by bucket
ownership changes.

Migration history is stored in the same catalog file when catalog writes are
enabled. Query it with REST `GET /api/sharding/migrations` or gRPC
`GetShardMigrationHistory`. Matching shard-directory entries are also moved to
the destination shard in the pending catalog map. Failed, verification-failed,
and catalog-apply-failed outcomes include `RequiresOperatorRecovery` and
`RecoveryAction` so Admin can surface recoverable movement states.

Read-only fan-out is available for diagnostics and Admin views through REST
`POST /api/sharding/sql/read-all` or gRPC `ExecuteReadOnlySqlOnAllShards`. The
daemon rejects DDL/DML before routing the request and returns one result per
shard. Use `/api/sharding/sql/execute-all` only for explicit operator actions
such as schema setup.

### API-Key Security

Set `CSharpDB:Daemon:Security:Mode=ApiKey` to protect both REST `/api/*` and
gRPC calls. Missing or wrong REST keys return `401 Unauthorized`; missing or
wrong gRPC keys return `Unauthenticated`. The standard gRPC health service's
exact `Check` and `Watch` methods are intentionally anonymous when health is
enabled so orchestrators can probe the host; application RPCs remain protected.
Disabling `Health:Enabled` removes the service rather than leaving those
anonymous methods mapped.

`CSharpDB.Client` sends the key for both HTTP and gRPC transports:

```csharp
await using var client = CSharpDbClient.Create(new CSharpDbClientOptions
{
    Transport = CSharpDbTransport.Grpc,
    Endpoint = "https://db-host:5821",
    ApiKey = "replace-with-a-secret",
});
```

The default header is `X-CSharpDB-Api-Key`. Override it with
`CSharpDB:Daemon:Security:ApiKeyHeaderName` on the daemon and
`CSharpDbClientOptions.ApiKeyHeaderName` on the client.

This is shared-secret authentication only. It does not provide JWT, RBAC, mTLS,
per-user auditing, or TLS termination.

Diagnostics use the same policy for REST and gRPC. In `ApiKey` mode a correct
key is required. In `None` mode diagnostics are loopback-only and fail closed
when the remote address is null, wildcard, or non-loopback;
`AllowInsecureRemoteDiagnostics=true` is the explicit override for
non-loopback access. Query detail additionally requires
`AllowSensitiveQueryDetailAccess=true` in either mode. REST reports missing or
wrong keys as `401` and other denials as `403`; gRPC reports
`Unauthenticated` and `PermissionDenied` respectively.

## Local Development

Run directly from source:

```powershell
dotnet run --project src/CSharpDB.Daemon/CSharpDB.Daemon.csproj
```

Run with an explicit database path and port:

```powershell
$env:ConnectionStrings__CSharpDB = "Data Source=C:\\data\\sample.db"
$env:ASPNETCORE_URLS = "http://localhost:5820"
dotnet run --project src/CSharpDB.Daemon/CSharpDB.Daemon.csproj
```

The listener starts before database initialization completes. Use
`/health/ready` or the standard gRPC health service to wait until the database
is ready for work.

If you want to start the daemon together with the admin UI, use the helper
scripts documented in [`scripts/README.md`](../../scripts/README.md).

## Client Connection

The intended consumer is `CSharpDB.Client`.

gRPC example:

```csharp
using CSharpDB.Client;

await using var client = CSharpDbClient.Create(new CSharpDbClientOptions
{
    Transport = CSharpDbTransport.Grpc,
    Endpoint = "http://localhost:5820",
});

var info = await client.GetInfoAsync();
var tables = await client.GetTableNamesAsync();
```

HTTP/REST example against the same daemon:

```csharp
using CSharpDB.Client;

await using var client = CSharpDbClient.Create(new CSharpDbClientOptions
{
    Transport = CSharpDbTransport.Http,
    Endpoint = "http://localhost:5820",
});

var info = await client.GetInfoAsync();
```

Shard-admin example for a sharded daemon:

```csharp
using CSharpDB.Client;

await using var shardAdmin = CSharpDbClient.CreateShardAdmin(new CSharpDbClientOptions
{
    Transport = CSharpDbTransport.Grpc,
    Endpoint = "http://localhost:5820",
});

var map = await shardAdmin.GetShardMapAsync();
var status = await shardAdmin.GetShardStatusAsync();
var preview = await shardAdmin.ResolveRouteAsync(new CSharpDbRouteContext
{
    Keyspace = "orders_by_month",
    Key = "2026-06",
});
```

The same surface is available through REST under `/api/sharding/map`,
`/api/sharding/resolve`, `/api/sharding/status`, and
`/api/sharding/sql/execute-all`. Read-only fan-out is available through REST
`/api/sharding/sql/read-all` and gRPC `ExecuteReadOnlySqlOnAllShards`; it
validates SQL before fan-out and returns per-shard results without combining
them into one distributed query result. Catalog mode adds
`/api/sharding/catalog`, `/api/sharding/catalog/validate`,
`/api/sharding/catalog/apply`, and `/api/sharding/migrations`; exact-key
movement uses `/api/sharding/migrations/exact-route-key`, and bucket-range
movement uses `/api/sharding/migrations/bucket-range`. These
endpoints are for topology, route simulation, health checks, explicit schema
setup, read-only diagnostics, operator-managed catalog updates, and exact
route-key or bucket-range movement; they do not enable automatic cross-shard
SQL.

Notes:

- use `Transport = Grpc` for the generated RPC contract
- use `Transport = Http` for REST/JSON routes under `/api`
- set `Endpoint` to the daemon base address, not the raw RPC path
- the client handles the generated gRPC and REST contracts internally
- for remote hosts, prefer `https://...` or private-network `http://...` endpoints with long-lived client reuse
- set `ApiKey` when the daemon is running with `Security:Mode=ApiKey`

## Deployment Patterns

### 1. Developer Machine

Best when:

- you want a reusable local database process
- you are testing the remote transport

Typical setup:

```powershell
$env:ConnectionStrings__CSharpDB = "Data Source=C:\\data\\dev.db"
$env:ASPNETCORE_URLS = "http://localhost:5820"
dotnet run --project src/CSharpDB.Daemon/CSharpDB.Daemon.csproj
```

### 2. Service Host Or VM

Best when:

- one app or a small group of internal services needs a shared database process
- the host is under your operational control

Typical pattern:

1. publish the daemon
2. place the binary and config under a dedicated service directory
3. store the database on persistent local disk
4. bind the daemon to a private interface or reverse proxy
5. run it under a dedicated service account

Publish example:

```powershell
dotnet publish src/CSharpDB.Daemon/CSharpDB.Daemon.csproj -c Release -o .\\artifacts\\daemon
```

Self-contained Windows publish:

```powershell
dotnet publish src/CSharpDB.Daemon/CSharpDB.Daemon.csproj -c Release -r win-x64 --self-contained true -o .\\artifacts\\daemon-win-x64
```

Self-contained Linux publish:

```powershell
dotnet publish src/CSharpDB.Daemon/CSharpDB.Daemon.csproj -c Release -r linux-x64 --self-contained true -o ./artifacts/daemon-linux-x64
```

Release archive publish:

```powershell
$Version = (Read-Host 'Release version without the v prefix').Trim()
if ($Version -notmatch '^[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?$') {
  throw 'Enter a semantic release version in major.minor.patch form.'
}
.\scripts\Publish-CSharpDbDaemonRelease.ps1 -Version $Version -Runtime win-x64
.\scripts\Publish-CSharpDbDaemonRelease.ps1 -Version $Version -Runtime linux-x64
.\scripts\Publish-CSharpDbDaemonRelease.ps1 -Version $Version -Runtime osx-arm64
```

### 3. Sidecar-Style Deployment

Best when:

- a single application should own the database process
- you want remote transport semantics without exposing the database broadly

Typical pattern:

- run the daemon on the same machine or container network as the app
- bind to localhost or a private container port
- point only the colocated app at the daemon

## Release Archives

Tagged releases now attach self-contained daemon archives:

- `csharpdb-daemon-v{version}-win-x64.zip`
- `csharpdb-daemon-v{version}-linux-x64.tar.gz`
- `csharpdb-daemon-v{version}-osx-arm64.tar.gz`
- `SHA256SUMS.txt`

Each archive contains the daemon executable, production-ready default config,
this README, and service install assets under `service/`.

Verify an archive before installing:

```bash
sha256sum -c SHA256SUMS.txt
```

For a maintainer/operator walkthrough that explains which scripts are part of
the release cycle and which scripts are run after downloading an archive, see
[`scripts/README.md`](../../scripts/README.md).

## Example Service Setup

The release archives include service scripts and templates. The scripts copy the
extracted archive into an install directory, write `appsettings.Production.json`,
configure the database path and bind URL, and register the OS service.

### Windows Service

Run from an elevated PowerShell session inside the extracted Windows archive:

```powershell
.\service\windows\install-csharpdb-daemon.ps1 -Start
```

Defaults:

- service name: `CSharpDBDaemon`
- install directory: `C:\Program Files\CSharpDB\Daemon`
- data directory: `C:\ProgramData\CSharpDB`
- bind URL: `http://127.0.0.1:5820`

Override defaults:

```powershell
.\service\windows\install-csharpdb-daemon.ps1 `
  -ServiceName CSharpDBDaemon `
  -InstallDirectory "C:\Services\CSharpDB" `
  -DataDirectory "D:\Data\CSharpDB" `
  -Url "http://0.0.0.0:5820" `
  -Force `
  -Start
```

Uninstall:

```powershell
.\service\windows\uninstall-csharpdb-daemon.ps1
```

### systemd

Run from inside the extracted Linux archive:

```bash
sudo ./service/linux/install-csharpdb-daemon.sh --start
```

Defaults:

- service name: `csharpdb-daemon`
- install directory: `/opt/csharpdb-daemon`
- data directory: `/var/lib/csharpdb`
- service user/group: `csharpdb`
- bind URL: `http://127.0.0.1:5820`

Override defaults:

```bash
sudo ./service/linux/install-csharpdb-daemon.sh \
  --install-dir /srv/csharpdb-daemon \
  --data-dir /srv/csharpdb-data \
  --url http://0.0.0.0:5820 \
  --force \
  --start
```

Uninstall:

```bash
sudo ./service/linux/uninstall-csharpdb-daemon.sh
```

### launchd

Run from inside the extracted macOS archive:

```bash
sudo ./service/macos/install-csharpdb-daemon.sh --start
```

Defaults:

- service label: `com.csharpdb.daemon`
- install directory: `/usr/local/lib/csharpdb-daemon`
- data directory: `/usr/local/var/csharpdb`
- bind URL: `http://127.0.0.1:5820`

Override defaults:

```bash
sudo ./service/macos/install-csharpdb-daemon.sh \
  --install-dir /usr/local/lib/csharpdb-daemon \
  --data-dir /usr/local/var/csharpdb \
  --url http://0.0.0.0:5820 \
  --force \
  --start
```

Uninstall:

```bash
sudo ./service/macos/uninstall-csharpdb-daemon.sh
```

## Upgrade And Configuration

To upgrade, extract the newer archive and rerun the matching install script with
the same service name, data directory, and `--force` / `-Force`. The scripts
replace the installed daemon files but do not delete the database directory.

The generated production config keeps the current daemon defaults:

- `OpenMode = HybridIncrementalDurable`
- `ImplicitInsertExecutionMode = ConcurrentWriteTransactions`
- `UseWriteOptimizedPreset = true`

Service-level environment variables still override JSON configuration. The
supported keys remain the standard daemon settings:

- `ConnectionStrings__CSharpDB`
- `ASPNETCORE_URLS`
- `CSharpDB__Daemon__EnableRestApi`
- `CSharpDB__Daemon__Security__Mode`
- `CSharpDB__Daemon__Security__ApiKey`
- `CSharpDB__Daemon__Security__ApiKeyHeaderName`
- `CSharpDB__Daemon__Security__AllowInsecureRemoteDiagnostics`
- `CSharpDB__Daemon__Security__AllowSensitiveQueryDetailAccess`
- `CSharpDB__Observability__Enabled`
- `CSharpDB__Observability__OpenTelemetry__Enabled`
- `CSharpDB__Observability__OpenTelemetry__SamplingRatio`
- `CSharpDB__Observability__OpenTelemetry__Otlp__Enabled`
- `CSharpDB__Observability__OpenTelemetry__Console__Enabled`
- `CSharpDB__Observability__Prometheus__Enabled`
- `CSharpDB__Observability__Prometheus__Path`
- `CSharpDB__Observability__Prometheus__AllowInsecureRemoteAccess`
- `CSharpDB__Observability__Health__Enabled`
- `CSharpDB__Observability__Health__LivenessPath`
- `CSharpDB__Observability__Health__ReadinessPath`
- `CSharpDB__Observability__Health__ReadinessTimeout`
- standard OTLP exporter keys such as `OTEL_EXPORTER_OTLP_ENDPOINT`,
  `OTEL_EXPORTER_OTLP_PROTOCOL`, `OTEL_EXPORTER_OTLP_HEADERS`, and
  `OTEL_EXPORTER_OTLP_TIMEOUT`
- `CSharpDB__HostDatabase__OpenMode`
- `CSharpDB__HostDatabase__ImplicitInsertExecutionMode`
- `CSharpDB__HostDatabase__UseWriteOptimizedPreset`
- `CSharpDB__HostDatabase__HotTableNames__0`
- `CSharpDB__HostDatabase__HotCollectionNames__0`

## Storage And Filesystem Notes

Because the daemon uses the configured database file directly, treat the
database directory as durable application state.

Operational guidance:

- place the database on local persistent storage, not a transient temp folder
- back up both the `.db` and any active recovery artifacts according to your
  operational policy
- avoid having unrelated processes manipulate the same database files directly
  while the daemon is responsible for them

## Networking Notes

Native gRPC requires HTTP/2 semantics. For the default plaintext HTTP service
URL, `CSharpDB.Client` uses gRPC-Web compatibility for `Transport = Grpc` so
gRPC and REST can share the same base URL. REST uses ordinary HTTP semantics
under `/api`.

Practical guidance:

- local development can use `http://localhost:...`
- internal deployments should prefer private networking
- if you place the daemon behind a proxy or ingress, make sure that proxy
  correctly supports native gRPC or gRPC-Web, depending on the client path
- do not expose the daemon directly to untrusted clients; API-key mode should be
  combined with TLS termination, private networking, and operational controls

## Observability And Operations

Current state:

- the listener starts before database initialization and cached readiness
  reports startup, recovery, initialization failure, maintenance, and shutdown
- structured CSharpDB events are available through the standard host logging
  pipeline when observability is enabled
- optional OpenTelemetry trace and metric export uses the `CSharpDB` source and
  meter with parent-based ratio sampling; the daemon service-name default is
  `CSharpDB.Daemon`
- optional Prometheus scraping remains available in a gRPC-only daemon and is
  served on the normal Kestrel listener selected by `ASPNETCORE_URLS`
- when `Health:Enabled=true`, HTTP `/health/live` and `/health/ready` return only
  `{ "status": "healthy" }` or `{ "status": "unhealthy" }`; liveness tracks
  the process while readiness tracks the cached database-host state
- the standard gRPC Health service maps both the overall empty service name and
  `csharpdb.database` to the same cached readiness state; `Check` and `Watch`
  remain available in API-key mode
- `Health:Enabled=false` maps neither the HTTP routes nor the standard gRPC
  service, so the health authentication exemptions have no routable target
- full restore and exclusive foreign-key apply, reindex, and vacuum calls keep
  readiness unhealthy until a `GetInfoAsync` reopen check succeeds within
  `Health:ReadinessTimeout`; failed verification remains not-ready for
  background recovery
- `/api/info` is available when REST hosting is enabled
- REST and gRPC expose the same optional runtime summary, capped active/recent
  queries, bounded plan summary, capped sessions, and separately authorized
  query-detail capability
- diagnostics calls do not observe themselves; session snapshots merge
  in-flight HTTP/gRPC host requests with underlying database sessions when
  runtime diagnostics are enabled
- unsupported configured clients return REST `501 Not Implemented` or gRPC
  `Unimplemented`

REST uses the six `/api/diagnostics` routes documented by `CSharpDB.Api` when
REST hosting is enabled. gRPC exposes `GetRuntimeDiagnostics`,
`GetActiveQueries`, `GetRecentQueries`, `GetQueryPlanDiagnostics`,
`GetSessions`, and `GetQueryDetail`. Both transports preserve the same runtime
identity and availability envelopes. Ordinary diagnostics never return SQL,
values, credentials, connection strings, or paths; query detail is the only
captured-SQL surface.

Request cancellation flows into diagnostics and other async host operations,
but it is cooperative. Parsing, planning, and synchronous fast paths may finish
before observing cancellation. There is no query/session termination RPC.

OTLP and console exporters are explicit opt-ins. Keep collector endpoints and
credentials in standard `OTEL_EXPORTER_OTLP_ENDPOINT`,
`OTEL_EXPORTER_OTLP_PROTOCOL`, `OTEL_EXPORTER_OTLP_HEADERS`, and
`OTEL_EXPORTER_OTLP_TIMEOUT` environment variables. Prometheus uses the daemon
security configuration: API-key mode returns `401` for an invalid key; security
mode `None` accepts only the actual loopback peer and ignores forwarded address
headers. `CSharpDB:Observability:Prometheus:AllowInsecureRemoteAccess=true`
permits unauthenticated non-loopback scrapes and emits a startup warning. A
remote rejection returns `403`; a disabled exporter is not mapped and returns
`404`. The exact configured path must not collide with REST, gRPC, OpenAPI,
Scalar, or health routes, and a custom path does not leave `/metrics` mapped.

The canonical span names/attributes, complete metric name/kind/unit/tag schema,
privacy rules, and temporality/version policy are in the
[CSharpDB.Observability contract](../CSharpDB.Observability/README.md#phase-4-trace-and-metric-schema).
Signal enablement is exact:

| Observability | OpenTelemetry | Prometheus | Daemon behavior |
| --- | --- | --- | --- |
| disabled | disabled | disabled | No telemetry provider, exporter, background exporter service, or scrape route is registered. |
| enabled | disabled | disabled | Configured history/logging may run; no CSharpDB trace/metric provider is registered. |
| enabled | enabled | either | CSharpDB tracing and metrics providers are registered; console and OTLP export still require their own flags. |
| enabled | disabled | enabled | Metrics and the exact protected scrape route are registered without tracing, including when the REST API surface is disabled. |

Enabling OpenTelemetry or Prometheus while global observability is disabled is
invalid. Enabling OpenTelemetry without console or OTLP creates in-process
providers but no export destination or outbound exporter loop. REST and gRPC
server activities parent the logical database query span; the engine adopts
that carried span rather than creating a duplicate. Prometheus exemplars are
disabled so trace ids do not enter the scrape surface.

Current support boundary: automatic physical checkpoints and startup WAL
recovery publish metrics but not physical spans. Ownerless path-only static
restore validation/restore, reindex, vacuum, and foreign-key migration calls
have no runtime telemetry identity; daemon/client-owned operations are the
observable path. The BCL libraries retain their existing trimming/NativeAOT
contract, but the daemon does not make a NativeAOT-hosting claim; supported
publish and package qualification remain release evidence, not an assumption.

Not implemented yet in this host:

- a single aggregate `/health` endpoint (use `/health/live` and
  `/health/ready`)
- role-based or per-user authorization
- TLS-specific configuration helpers
- a query/session kill endpoint

For broader future direction, see the
[CSharpDB roadmap](https://csharpdb.com/roadmap.html).

## Troubleshooting

### The client cannot connect

Check:

- the daemon is running
- `Endpoint` points at the daemon base address
- `Transport = Grpc` or `Transport = Http` is set in `CSharpDbClientOptions`
- the bound URL in `ASPNETCORE_URLS` is reachable from the client

### REST returns 404 under `/api`

Check whether `CSharpDB:Daemon:EnableRestApi` or
`CSharpDB__Daemon__EnableRestApi` has been set to `false`.

### Readiness stays unhealthy

Check:

- `ConnectionStrings:CSharpDB` is present and valid
- the database directory exists
- the daemon process has read/write access to that directory

### gRPC works locally but fails behind infrastructure

Check:

- HTTP/2 support through the full request path
- proxy or ingress gRPC support
- whether TLS termination changed protocol handling

## Source Layout

Important files:

- [`Program.cs`](./Program.cs) - daemon host startup and service wiring
- [`Grpc/CSharpDbRpcService.cs`](./Grpc/CSharpDbRpcService.cs) - gRPC server implementation
- [`../CSharpDB.Api/CSharpDbRestApiHostExtensions.cs`](../CSharpDB.Api/CSharpDbRestApiHostExtensions.cs) - shared REST host wiring
- [`appsettings.json`](./appsettings.json) - default configuration
- [`../CSharpDB.Client/Protos/csharpdb_rpc.proto`](../CSharpDB.Client/Protos/csharpdb_rpc.proto) - transport contract

## Status

This README documents the current daemon implementation, service packaging,
REST/gRPC host consolidation, liveness/readiness and standard gRPC health,
opt-in API-key security, and runtime diagnostics.
Role-based authorization, TLS/mTLS helpers, and marketplace distribution remain
tracked in the [CSharpDB roadmap](https://csharpdb.com/roadmap.html).
