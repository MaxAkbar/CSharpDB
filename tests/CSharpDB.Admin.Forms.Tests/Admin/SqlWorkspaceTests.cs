using CSharpDB.Engine;
using CSharpDB.Admin.Services;
using CSharpDB.Client;
using CSharpDB.DevOps;
using Microsoft.JSInterop;

namespace CSharpDB.Admin.Forms.Tests.Admin;

public sealed class SqlWorkspaceTests
{
    private static CaptureSlot Slot(string[] columns, params object?[][] rows) => new("database", new(columns,rows));

    [Fact]
    public async Task FailedWorkspaceWriteReportsStorageErrorWithoutAnnouncingChange()
    {
        var failure = new JSException("Storage denied\n    at sqlWorkspace.change");
        var store = new SqlWorkspaceStore(new WorkspaceJs(invokeError: failure));
        bool changed = false;
        store.Changed += _ => changed = true;

        var error = await Assert.ThrowsAsync<IOException>(() => store.ChangeAsync("scope", "clear"));

        Assert.Same(failure, error.InnerException);
        Assert.DoesNotContain("sqlWorkspace.change", error.Message);
        Assert.False(changed);
    }

    [Fact]
    public async Task DisconnectWhileClosingWorkspaceResponseDoesNotAnnounceSuccess()
    {
        var failure = new JSDisconnectedException("Circuit disconnected");
        var store = new SqlWorkspaceStore(new WorkspaceJs(disposeError: failure));
        bool changed = false;
        store.Changed += _ => changed = true;

        var error = await Assert.ThrowsAsync<IOException>(() => store.ChangeAsync("scope", "clear"));

        Assert.Same(failure, error.InnerException);
        Assert.Contains("Reconnect", error.Message);
        Assert.False(changed);
    }

    [Fact]
    public async Task WorkspaceCancellationIsNotReportedAsStorageFailure()
    {
        var canceled = new OperationCanceledException();
        var store = new SqlWorkspaceStore(new WorkspaceJs(invokeError: canceled));

        Assert.Same(canceled, await Assert.ThrowsAnyAsync<OperationCanceledException>(() => store.ChangeAsync("scope", "read")));
    }

    [Fact]
    public async Task WorkspaceNotifiesOnlyForSuccessfulWrites()
    {
        var store = new SqlWorkspaceStore(new WorkspaceJs());
        var changes = new List<string>();
        store.Changed += changes.Add;

        await store.ChangeAsync("read-scope", "read");
        await store.ChangeAsync("write-scope", "clear");

        Assert.Equal("write-scope", Assert.Single(changes));
    }

    private sealed class WorkspaceJs(Exception? invokeError = null, Exception? disposeError = null)
        : IJSRuntime, IJSStreamReference
    {
        private static readonly byte[] Response = """{"history":[],"snippets":[],"paused":false}"""u8.ToArray();
        public long Length => Response.Length;

        public ValueTask<T> InvokeAsync<T>(string identifier, object?[]? args) =>
            invokeError is null ? ValueTask.FromResult((T)(object)this) : ValueTask.FromException<T>(invokeError);

        public ValueTask<T> InvokeAsync<T>(string identifier, CancellationToken cancellationToken, object?[]? args) =>
            throw new NotSupportedException();

        public ValueTask<Stream> OpenReadStreamAsync(long maxAllowedSize, CancellationToken cancellationToken) =>
            ValueTask.FromResult<Stream>(new MemoryStream(Response, writable: false));

        public ValueTask DisposeAsync() =>
            disposeError is null ? ValueTask.CompletedTask : ValueTask.FromException(disposeError);
    }

    [Fact]
    public void PersonalScopeRemovesCredentialsAndSeparatesDatabaseAndRoute()
    {
        string scope = SqlWorkspaceStore.Scope("https://name:password@host.test/a?token=secret", "one", "two");
        Assert.Equal(scope, SqlWorkspaceStore.Scope("https://host.test/a","one","two"));
        Assert.NotEqual(scope, SqlWorkspaceStore.Scope("https://host.test/b","one","two"));
        Assert.NotEqual(scope, SqlWorkspaceStore.Scope("https://host.test/a","one","three"));
        Assert.NotEqual(SqlWorkspaceStore.Scope("https://host.test",null,null,"db1"),
            SqlWorkspaceStore.Scope("https://host.test",null,null,"db2"));
    }

    [Fact]
    public void MultisetAndCompositeKeyPreserveTypedValues()
    {
        var before = Slot(["id","part","amount"], [1L,new byte[]{2},9007199254740992.01m], [2L,new byte[]{3},null]);
        var after = Slot(["amount","id","part"], [null,2L,new byte[]{3}], [9007199254740992.02m,1L,new byte[]{2}]);
        var change = Assert.Single(CapturedResultComparison.Compare(before, after, ["id","part"]));
        Assert.Equal("Changed", change.Change);
        Assert.Equal(9007199254740992.02m, change.After![2]);
        var diff = CapturedResultComparison.Compare(Slot(["x"], [1L],[1L],[null]), Slot(["x"], [null],[1L]), []);
        Assert.Equal("Removed", Assert.Single(diff).Change);
    }

    [Fact]
    public void RejectsAmbiguousColumnsAndUnusableKeys()
    {
        var left = Slot(["id"], [1L]);
        Assert.Throws<ArgumentException>(() => CapturedResultComparison.Compare(left,Slot(["id","ID"]), []));
        Assert.Throws<ArgumentException>(() => CapturedResultComparison.Compare(left,Slot(["x"]), []));
        Assert.Throws<ArgumentException>(() => CapturedResultComparison.Compare(left,Slot(["id"], [1L],[1L]), ["id"]));
        Assert.Throws<ArgumentException>(() => CapturedResultComparison.Compare(left,Slot(["id"], new object?[]{null}), ["id"]));
        Assert.Throws<ArgumentException>(() => CapturedResultComparison.Compare(left,left with { Scope="other" }, []));
    }

    [Fact]
    public async Task DirectCaptureExecutesOnceAndComparisonDoesNotExecuteSql()
    {
        var ct = TestContext.Current.CancellationToken;
        int calls = 0;
        var options = new CSharpDB.Engine.DatabaseOptions().ConfigureFunctions(functions => functions.AddScalar(
            "count_capture", 0, new CSharpDB.Primitives.DbScalarFunctionOptions(CSharpDB.Primitives.DbType.Integer),
            (_, _) => CSharpDB.Primitives.DbValue.FromInteger(++calls)));
        await using var client = CSharpDbClient.Create(new(){ DataSource = ":memory:", DirectDatabaseOptions = options });
        var capture = QueryCapture.Require(client);
        var first = new CaptureSlot("test",await capture.CaptureQueryAsync("SELECT count_capture() AS n",ct));
        var second = new CaptureSlot("test",await capture.CaptureQueryAsync("SELECT count_capture() AS n",ct));
        Assert.Equal(2, calls);
        Assert.Equal(2, CapturedResultComparison.Compare(first, second, []).Count);
        Assert.Equal(2, calls);
        using var cancel = new CancellationTokenSource();
        cancel.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => capture.CaptureQueryAsync("SELECT count_capture()",cancel.Token));
        Assert.Equal(2,calls);
    }

    [Fact]
    public async Task DirectCaptureRejectsFirstRowBeyondLimit()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var client = CSharpDbClient.Create(new(){ DataSource = ":memory:" });
        Assert.Null((await client.ExecuteSqlAsync("CREATE TABLE digits (n INTEGER)", ct)).Error);
        Assert.Null((await client.ExecuteSqlAsync("INSERT INTO digits VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)", ct)).Error);
        const string sql = "SELECT a.n FROM digits a CROSS JOIN digits b CROSS JOIN digits c CROSS JOIN digits d CROSS JOIN digits e";
        var capture = QueryCapture.Require(client);
        Assert.Equal(QueryCapture.MaxRows,(await capture.CaptureQueryAsync(sql,ct)).Rows.Count);
        await Assert.ThrowsAsync<InvalidOperationException>(() => capture.CaptureQueryAsync(sql + " UNION ALL SELECT 1",ct));
    }

    [Fact]
    public async Task DecodeRequiresCompleteStreamAndHonorsExactLimits()
    {
        var ct = TestContext.Current.CancellationToken;
        QueryCapture.CheckBounds(100000, 64L * 1024 * 1024);
        Assert.Throws<InvalidOperationException>(() => QueryCapture.CheckBounds(100001,1));
        Assert.Throws<InvalidOperationException>(() => QueryCapture.CheckBounds(1,64L * 1024 * 1024 + 1));
        var data = new byte[QueryCapture.ChunkBytes + 31];
        var payload = new CapturedQuery(["blob","decimal"], [new object?[]{data,decimal.MaxValue}]);
        var chunks = QueryCapture.Encode(payload,ct).ToArray();
        Assert.All(chunks,chunk => Assert.InRange(chunk.Length,1,QueryCapture.ChunkBytes));
        var bytes = chunks.SelectMany(x => x).ToArray();
        var decoded = await QueryCapture.DecodeAsync(new MemoryStream(bytes),ct);
        Assert.Equal(decimal.MaxValue, Assert.Single(decoded.Rows)[1]);
        Assert.Equal(data, Assert.IsType<byte[]>(decoded.Rows[0][0]));
        await Assert.ThrowsAsync<EndOfStreamException>(() => QueryCapture.DecodeAsync(new MemoryStream(bytes[..^1]),ct));
    }

    [Fact]
    public async Task ExactPayloadBoundaryDecodesAndOneExtraByteIsRejected()
    {
        var ct = TestContext.Current.CancellationToken;
        // Size the blob against the actual protobuf records, including schema and cell tags.
        var schema = new CSharpDB.Client.Grpc.StringList { Values = { "payload" } };
        var prototype = CSharpDB.Client.Grpc.GrpcValueMapper.ToArray([new byte[1 << 22]]);
        int overhead = prototype.CalculateSize() - (1 << 22);
        int length = QueryCapture.MaxBytes - schema.CalculateSize() - overhead;
        var slot = new CapturedQuery(["payload"], [new object?[]{new byte[length]}]);
        using var stream = new MemoryStream(QueryCapture.MaxBytes + 12);
        foreach (var chunk in QueryCapture.Encode(slot, ct)) await stream.WriteAsync(chunk, ct);
        Assert.Equal(QueryCapture.MaxBytes + 12, stream.Length);
        stream.Position = 0;
        var result = await QueryCapture.DecodeAsync(stream,ct);
        Assert.Equal(length,Assert.IsType<byte[]>(Assert.Single(result.Rows)[0]).Length);
        stream.Position = 4 + schema.CalculateSize();
        var header = BitConverter.GetBytes(length + overhead + 1);
        await stream.WriteAsync(header, ct);
        stream.Position = 0;
        await Assert.ThrowsAsync<InvalidOperationException>(() => QueryCapture.DecodeAsync(stream,ct));
    }

    [Fact]
    public async Task RenamePreviewUsesLiveCatalogAndNeverExecutesDraft()
    {
        var ct = TestContext.Current.CancellationToken;
        var path = Path.Combine(Path.GetTempPath(), $"rename-preview-{Guid.NewGuid():N}.db");
        try
        {
            await using var client = CSharpDbClient.Create(new(){DataSource=path});
            foreach (var sql in new[]{"CREATE TABLE src (id INTEGER)", "CREATE VIEW v AS SELECT id FROM src", "CREATE VIEW vv AS SELECT id FROM v",
                "CREATE TABLE audit (id INTEGER)", "CREATE TRIGGER audit_insert AFTER INSERT ON src BEGIN INSERT INTO audit VALUES (NEW.id); END",
                "CREATE VALIDATION RULE src_positive ON src.id AS id > 0 MESSAGE 'positive id'"})
                Assert.Null((await client.ExecuteSqlAsync(sql,ct)).Error);
            var catalog = await DefinitionCatalogService.ReadAsync(client, ct:ct);
            var analysis = new DefinitionDependencyService().Analyze(catalog,ct);
            var report = RenamePreviewService.Preview(analysis,"src",null,"new\" name");
            Assert.Equal("ALTER TABLE \"src\" RENAME TO \"new\"\" name\";",report.Sql);
            Assert.Contains(report.Findings,f => f.Category == ColumnImpactCategory.EngineRestriction && f.Path.Count == 2);
            foreach (var name in new[] {"audit_insert","src_positive"})
            {
                string id = catalog.Definitions.Single(d => d.Name == name).Id;
                Assert.Contains(report.Findings, f => f.ObjectId == id && f.Category == ColumnImpactCategory.EngineRestriction);
            }
            Assert.Throws<ArgumentException>(() => RenamePreviewService.Preview(analysis,"src",null,"v"));
            Assert.Contains(RenamePreviewService.Preview(analysis,"src","id","key").Findings,f => f.Category == ColumnImpactCategory.EngineRestriction);
            Assert.NotNull(await client.GetTableSchemaAsync("src",ct));
            Assert.False(RenamePreviewService.Preview(analysis with { Diagnostics = [new("v","line 1","unknown reference")] },"src",null,"new").Complete);
        }
        finally { File.Delete(path); }
    }
}
