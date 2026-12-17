using System.Runtime.CompilerServices;
using System.Text.Json;
using CSharpDB.Client;
using CSharpDB.Client.Models;
using CSharpDB.ImportExport.TableArchives;

namespace CSharpDB.DevOps.Tests;

public sealed class DataSyncCompletenessTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;
    private const string TableSql = "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT);";

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(125)]
    [InlineData(150)]
    public async Task CompleteScript_AppliesEveryDifference_WhilePreviewRemainsBounded(int preview)
    {
        await using var fixture = new Fixture();
        var source = await fixture.CreateAsync(TableSql,
            "INSERT INTO items VALUES " + string.Join(",", Enumerable.Range(1, 130).Select(i => $"({i}, 'source {i}')")) + ";");
        var target = await fixture.CreateAsync(TableSql,
            "INSERT INTO items VALUES " + string.Join(",", Enumerable.Range(1, 110).Select(i => $"({i}, '{(i <= 20 ? "source" : "target")} {i}')")
                .Concat(Enumerable.Range(201, 15).Select(i => $"({i}, 'delete')"))) + ";");
        var service = new DataComparisonService();
        var report = await CompareAsync(service, source, target, preview);

        Assert.Equal(20, report.Summary.SourceOnlyRows);
        Assert.Equal(90, report.Summary.ChangedRows);
        Assert.Equal(15, report.Summary.TargetOnlyRows);
        Assert.Equal(Math.Min(preview, 125), report.Rows.Count);
        Assert.Equal(report.Rows.Count, report.Summary.PreviewRowCount);
        string script = service.RenderSyncScript(report);
        Assert.Equal(20, Statements(script, "INSERT"));
        Assert.Equal(90, Statements(script, "UPDATE"));
        Assert.Equal(15, Statements(script, "DELETE"));

        using var json = JsonDocument.Parse(JsonSerializer.Serialize(report, new JsonSerializerOptions { IncludeFields = true }));
        Assert.Equal(report.Rows.Count, json.RootElement.GetProperty("Rows").GetArrayLength());
        Assert.DoesNotContain(json.RootElement.EnumerateObject(), p => p.Name.Contains("Script", StringComparison.OrdinalIgnoreCase));
        await ExecuteAsync(target, script);
        Assert.False((await CompareAsync(service, source, target, 0)).Summary.HasDifferences);
    }

    [Fact]
    public async Task CompleteScript_PreservesTypedValuesCompositeKeysAndRowVersionExclusion()
    {
        await using var fixture = new Fixture();
        const string schema = "CREATE TABLE items (tenant INTEGER NOT NULL, id INTEGER NOT NULL, name TEXT, amount DECIMAL(12,2), payload BLOB, version ROWVERSION, PRIMARY KEY (tenant, id));";
        var source = await fixture.CreateAsync(schema,
            "INSERT INTO items (tenant, id, name, amount, payload) VALUES (1, 1, 'O''Brien', 12.34, X'00FF'), (2, 1, NULL, 56.78, NULL), (2, 2, 'new', 90.12, X'ABCD');");
        var target = await fixture.CreateAsync(schema,
            "INSERT INTO items (tenant, id, name, amount, payload) VALUES (1, 1, 'old', 1.00, X'00'), (2, 1, 'old', 2.00, X'01'), (3, 1, 'delete', 3.00, NULL);");
        var service = new DataComparisonService();
        var report = await CompareAsync(service, source, target, 1, ["tenant", "id"]);
        string script = service.RenderSyncScript(report);
        Assert.Contains("'O''Brien'", script);
        Assert.Contains("WHERE tenant = 2 AND id = 1", script);
        Assert.DoesNotContain("version =", script, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("payload, version)", script, StringComparison.OrdinalIgnoreCase);
        await ExecuteAsync(target, script);
        Assert.False((await CompareAsync(service, source, target, 0, ["tenant", "id"])).Summary.HasDifferences);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task EmptyOrEqualTables_ProduceNoOpScript(bool populated)
    {
        await using var fixture = new Fixture();
        var source = await fixture.CreateAsync(TableSql);
        var target = await fixture.CreateAsync(TableSql);
        if (populated)
        {
            await ExecuteAsync(source, "INSERT INTO items VALUES (1, 'same');");
            await ExecuteAsync(target, "INSERT INTO items VALUES (1, 'same');");
        }
        var service = new DataComparisonService();
        var report = await CompareAsync(service, source, target, 0);
        Assert.False(report.Summary.HasDifferences);
        Assert.Contains("-- No data changes detected.", service.RenderSyncScript(report));
    }

    [Fact]
    public async Task Renderer_RejectsTruncatedAndDeserializedPreviews_ButAcceptsFullLegacyReports()
    {
        var service = new DataComparisonService();
        var source = new StaticTarget([Row(1, "insert"), Row(2, "insert")]);
        var target = new StaticTarget([]);
        var preview = await service.CompareAsync(source, target, Options(1, false), Ct);
        Assert.Contains("IncludeSyncScript", Assert.Throws<InvalidOperationException>(() => service.RenderSyncScript(preview)).Message);
        var full = await service.CompareAsync(source, target, Options(2, false), Ct);
        Assert.Equal(2, Statements(service.RenderSyncScript(full), "INSERT"));
        var captured = await service.CompareAsync(source, target, Options(1), Ct);
        var roundTrip = JsonSerializer.Deserialize<DataDiffReport>(JsonSerializer.Serialize(captured))!;
        Assert.Throws<InvalidOperationException>(() => service.RenderSyncScript(roundTrip));
    }

    [Fact]
    public void Renderer_RejectsUnresolvedDifferences()
    {
        var report = new DataDiffReport
        {
            Source = new StaticTarget([]).Descriptor, Target = new StaticTarget([]).Descriptor,
            TableName = "items", KeyColumns = ["id"], Rows = [],
            Summary = new DataDiffSummary { UnmatchedRows = 1 },
        };
        Assert.Contains("resolved", Assert.Throws<InvalidOperationException>(() => new DataComparisonService().RenderSyncScript(report)).Message);
    }

    [Fact]
    public async Task DuplicateKeys_PreventCompleteScriptGeneration()
    {
        var service = new DataComparisonService();
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => service.CompareAsync(
            new StaticTarget([Row(1, "first"), Row(1, "second")]), new StaticTarget([]), Options(0), Ct));
        Assert.Contains("duplicate key", error.Message);
    }

    [Theory]
    [InlineData("before")]
    [InlineData("after-read")]
    [InlineData("render")]
    public async Task Cancellation_DoesNotReturnPreparedReport(string phase)
    {
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        if (phase == "before") cancellation.Cancel();
        var source = new StaticTarget([Row(1, phase == "render" ? new CancelOnFormat(cancellation) : "insert")]);
        var target = new StaticTarget([], phase == "after-read" ? cancellation.Cancel : null);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => new DataComparisonService().CompareAsync(
            source, target, Options(0), cancellation.Token));
    }

    [Fact]
    public async Task ArchiveInput_GeneratesCompleteScriptWithZeroPreview()
    {
        string archive = Path.Combine(Path.GetTempPath(), $"csharpdb_sync_{Guid.NewGuid():N}.csdbtable");
        try
        {
            var schema = new CSharpDB.Primitives.TableSchema
            {
                TableName = "items",
                Columns =
                [
                    new() { Name = "id", Type = CSharpDB.Primitives.DbType.Integer, Nullable = false, IsPrimaryKey = true },
                    new() { Name = "name", Type = CSharpDB.Primitives.DbType.Text, Nullable = true },
                ],
            };
            CSharpDB.Primitives.DbValue[][] rows =
            [
                [CSharpDB.Primitives.DbValue.FromInteger(1), CSharpDB.Primitives.DbValue.FromText("one")],
                [CSharpDB.Primitives.DbValue.FromInteger(2), CSharpDB.Primitives.DbValue.FromText("two")],
            ];
            await TableArchiveWriter.WriteAsync(archive, schema, TableArchiveWriter.ToAsyncRows(rows, Ct), Ct);
            await using var fixture = new Fixture();
            var target = await fixture.CreateAsync(TableSql);
            var service = new DataComparisonService();
            var report = await service.CompareAsync(new TableArchiveDataCompareTarget(archive), new ClientDataCompareTarget(target), Options(0), Ct);
            Assert.Empty(report.Rows);
            Assert.Equal(2, report.Summary.SourceOnlyRows);
            await ExecuteAsync(target, service.RenderSyncScript(report));
            Assert.False((await service.CompareAsync(new TableArchiveDataCompareTarget(archive), new ClientDataCompareTarget(target), Options(0), Ct)).Summary.HasDifferences);
        }
        finally { File.Delete(archive); }
    }

    private static DataCompareOptions Options(int preview, bool capture = true, IReadOnlyList<string>? keys = null)
        => new() { TableName = "items", MaxPreviewRows = preview, IncludeSyncScript = capture, KeyColumns = keys ?? [] };
    private static Task<DataDiffReport> CompareAsync(DataComparisonService service, ICSharpDbClient source, ICSharpDbClient target, int preview, IReadOnlyList<string>? keys = null)
        => service.CompareAsync(new ClientDataCompareTarget(source), new ClientDataCompareTarget(target), Options(preview, keys: keys), Ct);
    private static int Statements(string script, string verb)
        => script.Split('\n').Count(line => line.StartsWith(verb + " ", StringComparison.Ordinal));
    private static IReadOnlyDictionary<string, object?> Row(long id, object? name)
        => new Dictionary<string, object?> { ["id"] = id, ["name"] = name };
    private static async Task ExecuteAsync(ICSharpDbClient client, string sql)
        => Assert.Null((await client.ExecuteSqlAsync(sql, Ct)).Error);

    private sealed class StaticTarget(IReadOnlyList<IReadOnlyDictionary<string, object?>> rows, Action? onRead = null) : IDataCompareTarget
    {
        public SchemaTargetDescriptor Descriptor { get; } = new() { Kind = DevOpsTargetKind.Database, DisplayName = "test", Location = "test" };
        public Task<TableSchema?> GetTableSchemaAsync(string tableName, CancellationToken ct = default)
            => Task.FromResult<TableSchema?>(new()
            {
                TableName = "items", Columns = [new() { Name = "id", Type = DbType.Integer, IsPrimaryKey = true }, new() { Name = "name", Type = DbType.Text }],
            });
        public async IAsyncEnumerable<IReadOnlyDictionary<string, object?>> ReadRowsAsync(TableSchema schema, [EnumeratorCancellation] CancellationToken ct = default)
        {
            await Task.CompletedTask;
            foreach (var row in rows) yield return row;
            onRead?.Invoke();
        }
    }

    private sealed class CancelOnFormat(CancellationTokenSource cancellation)
    {
        public override string ToString() { cancellation.Cancel(); return "cancelled"; }
    }

    private sealed class Fixture : IAsyncDisposable
    {
        private readonly List<(string Path, ICSharpDbClient Client)> _clients = [];
        public async Task<ICSharpDbClient> CreateAsync(params string[] statements)
        {
            string path = Path.Combine(Path.GetTempPath(), $"csharpdb_sync_{Guid.NewGuid():N}.db");
            var client = CSharpDbClient.Create(new CSharpDbClientOptions { DataSource = path });
            _clients.Add((path, client));
            await client.GetInfoAsync(Ct);
            foreach (string statement in statements) await ExecuteAsync(client, statement);
            return client;
        }
        public async ValueTask DisposeAsync()
        {
            foreach (var (path, client) in _clients)
            {
                await client.DisposeAsync();
                File.Delete(path); File.Delete(path + ".wal");
            }
        }
    }
}
