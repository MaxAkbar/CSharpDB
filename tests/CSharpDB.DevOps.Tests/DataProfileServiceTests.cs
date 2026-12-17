using System.Reflection;
using System.Text.Json;
using CSharpDB.Client;
using CSharpDB.Client.Models;

namespace CSharpDB.DevOps.Tests;

public sealed class DataProfileServiceTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Profile_ReportsTypedStatisticsWithoutChangingData()
    {
        await using var fixture = await Fixture.CreateAsync();
        var before = await fixture.Client.ExecuteSqlAsync("SELECT * FROM items;", Ct);
        var report = await ProfileAsync(fixture.Client, 10);
        Assert.False(report.HasMoreRows);
        Assert.Equal(5, report.RowsExamined);
        var name = report.Columns.Single(c => c.Name == "name");
        Assert.Equal(1, name.NullCount);
        Assert.Equal(20, name.NullPercentage);
        Assert.Equal(3, name.DistinctCount);
        Assert.Equal(1, name.RepeatedValueCount);
        Assert.Equal(1, name.EmptyStringCount);
        Assert.Equal(1, name.WhitespaceOnlyCount);
        Assert.Equal(0, name.MinimumLength);
        Assert.Equal(3, name.MaximumLength);
        Assert.Equal(2, name.TopValues[0].Count);
        Assert.Equal(40, name.TopValues[0].Percentage);
        var amount = report.Columns.Single(c => c.Name == "amount");
        Assert.Equal("1.5", amount.Minimum);
        Assert.Equal("4.5", amount.Maximum);
        Assert.Equal(3, amount.NumericMean);
        var id = report.Columns.Single(c => c.Name == "id");
        Assert.Equal("9007199254740993", id.Minimum);
        Assert.Equal("9007199254740997", id.Maximum);
        Assert.Equal(5, id.DistinctCount);
        var blob = report.Columns.Single(c => c.Name == "payload");
        Assert.Equal(2, blob.DistinctCount);
        Assert.Equal(2, blob.RepeatedValueCount);
        Assert.Equal(1, blob.MinimumLength);
        Assert.Equal(2, blob.TopValues[0].Count);
        var after = await fixture.Client.ExecuteSqlAsync("SELECT * FROM items;", Ct);
        Assert.Equal(JsonSerializer.Serialize(before.Rows), JsonSerializer.Serialize(after.Rows));
    }

    [Theory]
    [InlineData(1, 1, true)]
    [InlineData(5, 5, false)]
    [InlineData(10, 5, false)]
    public async Task RowLimit_ExcludesLookahead_AndDistinguishesCompleteScan(int limit, int count, bool more)
    {
        await using var fixture = await Fixture.CreateAsync();
        var report = await ProfileAsync(fixture.Client, limit);
        Assert.Equal(count, report.RowsExamined);
        Assert.Equal(more, report.HasMoreRows);
        Assert.Equal(count, report.Columns[0].DistinctCount);
        Assert.Equal(count, report.Columns[0].TopValues.Sum(v => v.Count));
    }

    [Fact]
    public async Task HighCardinality_WithholdsIncompleteFrequencies_AndPreservesOtherStatistics()
    {
        await using var fixture = await Fixture.CreateAsync();
        var report = await new DataProfileService().ProfileAsync(fixture.Client,
            new() { TableName = "items", MaxDistinctValues = 2 }, Ct);
        var id = report.Columns[0];
        Assert.Null(id.DistinctCount);
        Assert.Equal(3, id.DistinctLowerBound);
        Assert.Null(id.RepeatedValueCount);
        Assert.Empty(id.TopValues);
        Assert.Contains("More than 2", id.FrequencyNotice);
        Assert.Equal("9007199254740997", id.Maximum);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task EmptyAndAllNullColumns_HaveNoRanges_AndFinitePercentages(bool populated)
    {
        var client = Stub([new() { Name = "value", Type = DbType.Text }], populated ? [[null], [null]] : []);
        var report = await ProfileAsync(client, 10);
        var column = Assert.Single(report.Columns);
        Assert.Equal(populated ? 100 : 0, column.NullPercentage);
        Assert.Equal(0, column.DistinctCount);
        Assert.Equal(0, column.RepeatedValueCount);
        Assert.Null(column.MinimumLength);
        Assert.Null(column.NumericMean);
        Assert.Empty(column.TopValues);
        JsonSerializer.Serialize(report); // No NaN/Infinity in exportable statistics.
    }

    [Fact]
    public async Task LargeCellsAndNonFiniteValues_AreExplicitlyReported()
    {
        var client = Stub([new() { Name = "text", Type = DbType.Text }, new() { Name = "number", Type = DbType.Real }],
            [[new string('x', 1025), double.NaN], ["short", double.PositiveInfinity], ["short", 12.5]]);
        var report = await ProfileAsync(client, 10);
        Assert.Null(report.Columns[0].DistinctCount);
        Assert.Contains("size limit", report.Columns[0].FrequencyNotice);
        Assert.Equal(1025, report.Columns[0].MaximumLength);
        Assert.Equal(2, report.Columns[1].NonFiniteCount);
        Assert.Equal(12.5, report.Columns[1].NumericMean);
        JsonSerializer.Serialize(report);
    }

    [Fact]
    public async Task QuotedIdentifiers_AreReadSafely_AndNullsDoNotCollideWithText()
    {
        var client = Stub([new() { Name = "odd\"column", Type = DbType.Text }], [[null], ["NULL"], ["null"]]);
        ((ProfileProxy)(object)client).Schema = new() { TableName = "odd\"table", Columns = ((ProfileProxy)(object)client).Schema!.Columns };
        var report = await ProfileAsync(client, 10);
        Assert.Contains("\"odd\"\"column\"", ((ProfileProxy)(object)client).Sql);
        Assert.Contains("\"odd\"\"table\"", ((ProfileProxy)(object)client).Sql);
        Assert.Contains("LIMIT 11", ((ProfileProxy)(object)client).Sql);
        Assert.Equal(2, report.Columns[0].DistinctCount);
        Assert.Equal(1, report.Columns[0].NullCount);
    }

    [Theory]
    [InlineData("before")]
    [InlineData("query")]
    public async Task Cancellation_DoesNotPublishAPartialReport(string stage)
    {
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var client = Stub([new() { Name = "value", Type = DbType.Integer }], [[1L]]);
        if (stage == "before") cancellation.Cancel();
        else ((ProfileProxy)(object)client).OnQuery = cancellation.Cancel;
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => ProfileAsync(client, 10, cancellation.Token));
    }

    [Theory]
    [InlineData("missing")]
    [InlineData("query")]
    [InlineData("shape")]
    public async Task ReadFailures_RejectTheReport(string stage)
    {
        var client = Stub([new() { Name = "value", Type = DbType.Text }], [["one"]]);
        var proxy = (ProfileProxy)(object)client;
        if (stage == "missing") proxy.Schema = null;
        if (stage == "query") proxy.Result = new() { Error = "read failed" };
        if (stage == "shape") proxy.Result = new() { IsQuery = true, Rows = [[]] };
        await Assert.ThrowsAsync<InvalidOperationException>(() => ProfileAsync(client, 10));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(100001)]
    public async Task InvalidLimits_AreRejectedBeforeReading(int limit)
    {
        var client = Stub([], []);
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => ProfileAsync(client, limit));
        Assert.Null(((ProfileProxy)(object)client).Sql);
    }

    private static Task<DataProfileReport> ProfileAsync(ICSharpDbClient client, int limit, CancellationToken? ct = null)
        => new DataProfileService().ProfileAsync(client, new() { TableName = "items", MaxRows = limit }, ct ?? Ct);
    private static ICSharpDbClient Stub(ColumnDefinition[] columns, List<object?[]> rows)
    {
        var client = DispatchProxy.Create<ICSharpDbClient, ProfileProxy>();
        var proxy = (ProfileProxy)(object)client;
        proxy.Schema = new() { TableName = "items", Columns = columns };
        proxy.Result = new() { IsQuery = true, Rows = rows };
        return client;
    }
    public class ProfileProxy : DispatchProxy
    {
        public TableSchema? Schema;
        public SqlExecutionResult Result = null!;
        public string? Sql;
        public Action? OnQuery;
        protected override object? Invoke(MethodInfo? method, object?[]? args)
        {
            if (method?.Name == "GetTableSchemaAsync") return Task.FromResult(Schema);
            if (method?.Name == "ExecuteSqlAsync") { Sql = (string)args![0]!; OnQuery?.Invoke(); return Task.FromResult(Result); }
            throw new InvalidOperationException("Unexpected call: " + method?.Name);
        }
    }

    private sealed class Fixture : IAsyncDisposable
    {
        private readonly string _path = Path.Combine(Path.GetTempPath(), $"profile_{Guid.NewGuid():N}.db");
        public ICSharpDbClient Client { get; }
        private Fixture() => Client = CSharpDbClient.Create(new() { DataSource = _path });
        public static async Task<Fixture> CreateAsync()
        {
            var fixture = new Fixture();
            try
            {
                Assert.Null((await fixture.Client.ExecuteSqlAsync("CREATE TABLE items (id BIGINT PRIMARY KEY, name TEXT COLLATE NOCASE, amount DECIMAL(10,2), payload BLOB);", Ct)).Error);
                Assert.Null((await fixture.Client.ExecuteSqlAsync("INSERT INTO items VALUES (9007199254740993, 'Ada', 1.50, X'00'), (9007199254740994, 'ada', 2.50, X'00'), (9007199254740995, NULL, NULL, NULL), (9007199254740996, '', 3.50, X'FF'), (9007199254740997, ' ', 4.50, X'FF');", Ct)).Error);
                return fixture;
            }
            catch { await fixture.DisposeAsync(); throw; }
        }
        public async ValueTask DisposeAsync() { await Client.DisposeAsync(); File.Delete(_path); File.Delete(_path + ".wal"); }
    }
}
