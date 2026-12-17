using System.Text.Json;
using CSharpDB.Admin.Components.Shared;
using CSharpDB.Admin.Services;
using CSharpDB.Client;
using CSharpDB.Engine;
using CSharpDB.Primitives;
using Microsoft.AspNetCore.Components;
using Microsoft.AspNetCore.Components.Web;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;

namespace CSharpDB.Admin.Forms.Tests.Admin;

public sealed class PerformanceWorkbenchTests
{
    private static PlanOperator Node(int id, int? parent, string kind) =>
        new(id, parent, kind, 7, 1.5, 2, 1, 321, null, null, null, null, null, "completed", null);

    private static PerformanceMeasurement Measurement(params PlanOperator[] nodes) =>
        new(Guid.NewGuid(), "Test", DateTimeOffset.UtcNow, "SELECT 1", "scope", nodes);

    [Theory]
    [InlineData("")]
    [InlineData("DELETE FROM people")]
    [InlineData("EXPLAIN ANALYZE SELECT 1")]
    [InlineData("SELECT 1; SELECT 2")]
    [InlineData("SELECT 'x;'; /* comment */ DROP TABLE people")]
    [InlineData("UPDATE people SET a = 2")]
    [InlineData("INSERT INTO people VALUES (1)")]
    public void RejectsWritesAndScripts(string sql)
    {
        Assert.Throws<ArgumentException>(() => new PerformancePlan(sql, false));
        Assert.Throws<ArgumentException>(() => new PerformancePlan(sql, true));
    }

    [Theory]
    [InlineData("SELECT ';' AS item; -- comment")]
    [InlineData("WITH items AS (SELECT 1 AS id) SELECT * FROM items")]
    [InlineData("SELECT 1 UNION ALL SELECT 2")]
    public void QueryHasSeparatePreviewAndMeasurementCommands(string sql)
    {
        var preview = new PerformancePlan(sql, false);
        Assert.StartsWith("EXPLAIN ", preview.Command);
        Assert.Equal(preview.Command.Replace("EXPLAIN ", "EXPLAIN ANALYZE "), new PerformancePlan(sql, true).Command);
    }

    [Fact]
    public async Task OnlyMeasuringInvokesQueryAndOnlyOnce()
    {
        var ct = TestContext.Current.CancellationToken;
        int calls = 0;
        var options = new DatabaseOptions().ConfigureFunctions(f => f.AddScalar(
            "count_work", 1, new DbScalarFunctionOptions(DbType.Integer),
            (_, args) => { Interlocked.Increment(ref calls); return args[0]; }));
        await using var client = CSharpDbClient.Create(new() { DataSource = ":memory:", DirectDatabaseOptions = options });
        Assert.Null((await client.ExecuteSqlAsync("CREATE TABLE items (id INTEGER PRIMARY KEY)", ct)).Error);
        Assert.Null((await client.ExecuteSqlAsync("INSERT INTO items VALUES (1)", ct)).Error);

        const string sql = "SELECT count_work(id) AS item FROM items";
        var estimate = await new PerformancePlan(sql, false).ExecuteAsync(client, ct);
        Assert.All(estimate, op =>
        {
            Assert.Null(op.Actual);
            Assert.Null(op.Loops);
            Assert.Null(op.Microseconds);
        });
        Assert.Equal(0, calls);

        var measure = new PerformancePlan(sql, true);
        var actual = Measurement(await measure.ExecuteAsync(client, ct));
        Assert.Equal(1, calls);
        Assert.Equal(1, actual.Root.Actual);
        Assert.Equal(1, actual.Root.Loops);
        Assert.True(actual.Root.Microseconds >= 0);
        var next = Measurement(await measure.ExecuteAsync(client, ct));
        Assert.Equal(2, calls);
        Assert.All(PerformancePlan.Compare(actual, next), pair => Assert.Equal("Matched", pair.Change));

        using var cancel = new CancellationTokenSource();
        cancel.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => measure.ExecuteAsync(client, cancel.Token));
        Assert.Equal(2, calls);
    }

    [Fact]
    public async Task IndexChangeAndLegacyDiagnosticsUseRealOperatorTrees()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var client = CSharpDbClient.Create(new() { DataSource = ":memory:" });
        foreach (string command in new[]
        {
            "CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER, amount INTEGER)",
            "INSERT INTO orders VALUES (1,10,100),(2,20,200),(3,10,300),(4,30,400),(5,20,500)",
            "ANALYZE"
        }) Assert.Null((await client.ExecuteSqlAsync(command, ct)).Error);

        const string sql = "SELECT amount FROM orders WHERE customer_id = 10";
        var legacy = PerformancePlan.Parse(await client.ExecuteSqlAsync("EXPLAIN ESTIMATE FOR " + sql, ct), legacy: true);
        Assert.Contains(legacy, n => n.Decision != null);
        Assert.Equal(legacy.Length, PerformancePlan.Branches(legacy).Count);
        var query = new PerformancePlan(sql, true);
        var before = Measurement(await query.ExecuteAsync(client, ct));
        Assert.Equal(2, before.Root.Actual);
        Assert.Contains(before.Operators, n => n.Estimate.HasValue && n.Estimate != n.Actual);
        Assert.Null((await client.ExecuteSqlAsync("CREATE INDEX ix_orders_customer ON orders(customer_id)", ct)).Error);
        var after = Measurement(await query.ExecuteAsync(client, ct));
        Assert.Equal(before.Root.Actual, after.Root.Actual);
        Assert.Contains(PerformancePlan.Compare(before, after), pair =>
            pair.Change != "Matched" && pair.After?.Index == "ix_orders_customer");
        var empty = await new PerformancePlan("SELECT id FROM orders WHERE id = 42", true).ExecuteAsync(client, ct);
        Assert.Equal(0, empty[0].Actual);
    }

    [Fact]
    public void PairsInputsByPositionEvenWhenLocalIdentifiersChange()
    {
        var before = Measurement(Node(1, null, "query"), Node(2, 1, "join"),
            Node(3, 2, "index_lookup") with { Index = "ix_a" }, Node(4, 2, "scan"));
        var after = Measurement(Node(51, null, "query"), Node(61, 51, "join"),
            Node(70, 61, "index_lookup") with { Index = "ix_b" }, Node(71, 61, "sort"), Node(88, 71, "scan"),
            Node(90, null, "diagnostic") with { Diagnostic = "plan_truncated" });
        Assert.True(after.Truncated);
        var rows = PerformancePlan.Compare(before, after);
        Assert.Equal(["Matched", "Matched", "Changed", "Replaced", "Added"], rows.Select(row => row.Change));
        Assert.Equal("1.1.2.1", rows[^1].Path);
        Assert.Equal("Removed", PerformancePlan.Compare(after, before)[^1].Change);
        Assert.Throws<InvalidOperationException>(() => PerformancePlan.Compare(before, after with { Scope = "another" }));
        Assert.Equal("", PerformancePlan.Percent(0, 0));
        Assert.Equal("—", PerformancePlan.Difference(null, 3));
        Assert.Equal("+2", PerformancePlan.Difference(0, 2));
        Assert.StartsWith("-50", PerformancePlan.Percent(1000, 500));
    }

    [Fact]
    public void RejectsIncompleteOrCyclicPlans()
    {
        var root = Node(1, null, "query");
        Assert.Throws<InvalidDataException>(() => PerformancePlan.Parse(new() { IsQuery = true, ColumnNames = ["node_id"], Rows = [[1L]] }));
        Assert.Throws<InvalidDataException>(() => PerformancePlan.Branches([root, Node(2, 3, "unreachable")]));
        Assert.Throws<InvalidDataException>(() => PerformancePlan.Branches([root, Node(1, 1, "duplicate")]));
        Assert.Throws<InvalidDataException>(() => PerformancePlan.Branches([root, Node(2, null, "other")]));
    }

    [Fact]
    public void SavedMeasurementsPreserveLongCountsAndOlderWorkspaceDocuments()
    {
        var json = new JsonSerializerOptions(JsonSerializerDefaults.Web);
        var page = JsonSerializer.Deserialize<SqlWorkspacePage>("""{"history":[],"snippets":[],"paused":true}""", json)!;
        Assert.Empty(page.Measurements);
        var m = Measurement(Node(1, null, "query") with { Actual = 9007199254740993L, Cost = null });
        var encoded = JsonSerializer.Serialize(page with { Measurements = [m] }, json);
        Assert.Contains("\"actual\":\"9007199254740993\"", encoded);
        var read = JsonSerializer.Deserialize<SqlWorkspacePage>(encoded, json)!;
        Assert.True(read.Paused);
        Assert.Equal(m.Root, Assert.Single(read.Measurements).Root);
    }

    [Fact]
    public async Task OperatorGraphAndComparisonDisplayGapsAndEscapeSql()
    {
        var root = Node(1, null, "query");
        var before = Measurement(root, Node(2, 1, "table_scan") with { ObjectName = "<script>orders</script>" },
            Node(3, null, "diagnostic") with { Diagnostic = "plan_truncated" });
        var after = Measurement(root with { Actual = 1 }, Node(2, 1, "index_lookup")) with { Sql = "SELECT '<b>'" };
        using var services = new ServiceCollection().BuildServiceProvider();
        await using var renderer = new HtmlRenderer(services, NullLoggerFactory.Instance);
        await renderer.Dispatcher.InvokeAsync(async () =>
        {
            var graph = await renderer.RenderComponentAsync<ExecutionPlanGraph>(
                ParameterView.FromDictionary(new Dictionary<string, object?>
                {
                    [nameof(ExecutionPlanGraph.Nodes)] = before.Operators,
                    [nameof(ExecutionPlanGraph.Measured)] = true
                }));
            string html = graph.ToHtmlString();
            Assert.Contains("truncated", html);
            Assert.Contains("2 operators", html);
            Assert.Contains("Actual 2", html);
            Assert.Contains("Est. 7", html);
            Assert.Contains("-5", html);
            Assert.Contains("aria-expanded=\"true\"", html);
            Assert.Contains("&lt;script&gt;orders", html);
            var comparison = await renderer.RenderComponentAsync<PerformanceComparison>(
                ParameterView.FromDictionary(new Dictionary<string, object?>
                {
                    [nameof(PerformanceComparison.Before)] = before,
                    [nameof(PerformanceComparison.After)] = after
                }));
            string diff = comparison.ToHtmlString();
            Assert.Contains("plans are truncated", diff);
            Assert.Contains("SQL changed", diff);
            Assert.Contains("different row counts", diff);
            Assert.Contains("Replaced", diff);
            Assert.Contains("&lt;b&gt;", diff);
        });
    }

    [Fact]
    public void OpeningWorkbenchKeepsSourceSqlAndSeparatesRoutes()
    {
        var tabs = new TabManagerService();
        var source = tabs.OpenQueryTab("SELECT 1; SELECT 2");
        source.RouteKeyspace = "tenants";
        source.RouteKey = "orange";
        var a = tabs.OpenPerformanceWorkbench("SELECT 1", source);
        Assert.Equal("orange", a.RouteKey);
        Assert.Same(a, tabs.OpenPerformanceWorkbench("SELECT 1", source));
        source.RouteKey = "blue";
        var b = tabs.OpenPerformanceWorkbench("SELECT 1", source);
        Assert.NotSame(a, b);
        Assert.Equal("blue", tabs.OpenQueryTab(b.SqlText, b).RouteKey);
        Assert.Equal("SELECT 1; SELECT 2", source.SqlText);
    }
}
