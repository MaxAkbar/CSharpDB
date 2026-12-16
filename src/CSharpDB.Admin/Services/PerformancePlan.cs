using System.Globalization;
using System.Text.Json.Serialization;
using CSharpDB.Client;
using CSharpDB.Client.Models;
using CSharpDB.Sql;

namespace CSharpDB.Admin.Services;

// Keep 64-bit counts exact through the browser and WebView JSON stores.
[JsonNumberHandling(JsonNumberHandling.AllowReadingFromString | JsonNumberHandling.WriteAsString)]
public sealed record PlanOperator(
    int Id, int? Parent, string Kind, long? Estimate, double? Cost, long? Actual, long? Loops,
    long? Microseconds, string? Access, string? ObjectName, string? Index, string? Join,
    string? Predicate, string Status, string? Diagnostic,
    string? Decision = null, string? StatsSource = null, string? Detail = null)
{
    [JsonIgnore] public string Label => Kind.Replace('_', ' ');
    [JsonIgnore] public bool IsDiagnostic => Kind is "diagnostic" or "truncation";
}

public sealed record PerformanceMeasurement(Guid Id, string Name, DateTimeOffset Started, string Sql,
    string Scope, PlanOperator[] Operators)
{
    [JsonIgnore] public PlanOperator Root => Operators[0];
    [JsonIgnore] public bool Truncated => Operators.Any(n => n.Diagnostic == "plan_truncated" || n.Kind == "truncation");
}

internal sealed record PlanBranch(PlanOperator Node, string Path, int Depth, bool HasChildren, int[] Guides);
internal sealed record OperatorComparison(string Path, PlanOperator? Before, PlanOperator? After)
{
    public string Change => (Before, After) switch
    {
        (null, _) => "Added",
        (_, null) => "Removed",
        _ when Before.Kind != After.Kind || Before.ObjectName != After.ObjectName => "Replaced",
        _ when Before.Index != After.Index || Before.Access != After.Access || Before.Join != After.Join
            || Before.Predicate != After.Predicate => "Changed",
        _ => "Matched"
    };
}

internal sealed class PerformancePlan
{
    public string Command { get; }

    public PerformancePlan(string sql, bool measure)
    {
        var parts = SqlScriptParser.Parse(sql);
        if (parts.Count != 1 || parts[0].Statement is not (SelectStatement or WithStatement or CompoundSelectStatement))
            throw new ArgumentException("Select a single SELECT, read-only WITH, or compound SELECT query.");
        // Prefix the parsed statement, so leading empty statements and trailing comments stay out of the command.
        Command = (measure ? "EXPLAIN ANALYZE " : "EXPLAIN ") + parts[0].Text;
    }

    public async Task<PlanOperator[]> ExecuteAsync(ICSharpDbClient client, CancellationToken ct)
    {
        var result = await Task.Run(() => client.ExecuteSqlAsync(Command, ct), ct);
        ct.ThrowIfCancellationRequested();
        if (result.Error is not null) throw new InvalidOperationException(result.Error);
        return Parse(result);
    }

    public static PlanOperator[] Parse(SqlExecutionResult result, bool legacy = false)
    {
        if (!result.IsQuery || result.Rows is not { Count: > 0 and <= 500 } rows || result.ColumnNames is not { } columns)
            throw new InvalidDataException("The server did not return a supported execution plan.");
        var indexes = columns.Select((name, index) => (name, index))
            .ToDictionary(pair => pair.name, pair => pair.index, StringComparer.OrdinalIgnoreCase);
        var nodes = new List<PlanOperator>(rows.Count);
        foreach (var row in rows)
        {
            object? Read(string name)
            {
                if (!indexes.TryGetValue(name, out int i) || i >= row.Length)
                    throw new InvalidDataException($"Incomplete plan. Missing {name}.");
                return row[i];
            }
            long? Count(string name) => Read(name) switch
            {
                null => null,
                long n when n >= 0 => n,
                int n when n >= 0 => n,
                _ => throw new InvalidDataException($"Invalid plan value for {name}.")
            };
            string? Text(string name) => Read(name) as string;
            int id = checked((int)(Count("node_id") ?? throw new InvalidDataException("Missing plan node ID.")));
            int? parent = checked((int?)Count("parent_node_id"));
            string kind = Text(legacy ? "node_kind" : "operator_type") ?? throw new InvalidDataException("Missing operator type.");
            double? cost = Read("estimated_cost") is { } value ? Convert.ToDouble(value, CultureInfo.InvariantCulture) : null;
            long? estimate = Count("estimated_rows");
            nodes.Add(legacy
                ? new(id, parent, kind, estimate, cost, null, null, null, null, Text("target"), null, null,
                    null, Text("stats_state") ?? "", null, Text("decision"), Text("stats_source"), Text("detail"))
                : new(id, parent, kind, estimate, cost, Count("actual_rows"), Count("actual_loops"),
                    Count("elapsed_microseconds"), Text("access_path"), Text("object_name"), Text("index_name"),
                    Text("join_type"), Text("predicate"), Text("status") ?? "", Text("diagnostic_code")));
        }
        var plan = nodes.ToArray();
        Branches(plan);
        return plan;
    }

    // Use the position within each parent to compare shapes. Plan node IDs only identify nodes in one run.
    public static List<PlanBranch> Branches(PlanOperator[] nodes)
    {
        var children = nodes.Where(n => !n.IsDiagnostic).ToLookup(n => n.Parent);
        var roots = children[null].ToArray();
        if (roots.Length != 1 || roots[0] != nodes[0] || nodes.Length > 500)
            throw new InvalidDataException("Expected a single execution plan root.");
        var branches = new List<PlanBranch>();
        var seen = new HashSet<int>();
        var pending = new Stack<(PlanOperator Node, string Path, int Depth, int[] Guides)>();
        pending.Push((roots[0], "1", 0, []));
        while (pending.TryPop(out var item))
        {
            if (!seen.Add(item.Node.Id)) throw new InvalidDataException("Duplicate or cyclic execution plan node.");
            var inputs = children[item.Node.Id].ToArray();
            branches.Add(new(item.Node, item.Path, item.Depth, inputs.Length > 0, item.Guides));
            for (int i = inputs.Length - 1; i >= 0; i--)
            {
                int[] guides = i == inputs.Length - 1 ? item.Guides : [..item.Guides, item.Depth];
                pending.Push((inputs[i], $"{item.Path}.{i + 1}", item.Depth + 1, guides));
            }
        }
        if (branches.Count != nodes.Count(n => !n.IsDiagnostic))
            throw new InvalidDataException("The plan contains unreachable operators.");
        return branches;
    }

    public static OperatorComparison[] Compare(PerformanceMeasurement before, PerformanceMeasurement after)
    {
        if (before.Scope != after.Scope) throw new InvalidOperationException("Choose measurements from the same database and route.");
        var left = Branches(before.Operators).ToDictionary(b => b.Path, b => b.Node);
        var right = Branches(after.Operators).ToDictionary(b => b.Path, b => b.Node);
        return left.Keys.Union(right.Keys).Select(path =>
            new OperatorComparison(path, left.GetValueOrDefault(path), right.GetValueOrDefault(path))).ToArray();
    }

    public static string Count(long? value) => value?.ToString("N0") ?? "—";
    public static string Duration(long? microseconds) => microseconds is { } value
        ? (value / 1000m).ToString("N3") + " ms" : "—";
    public static string Difference(long? before, long? after, bool duration = false)
    {
        if (before is null || after is null) return "—";
        long delta = after.Value - before.Value;
        string number = duration ? Duration(delta) : Count(delta);
        return (delta > 0 ? "+" : "") + number;
    }

    public static string Percent(long? before, long? after)
    {
        if (before is not > 0 || after is null) return "";
        decimal change = (after.Value - before.Value) * 100m / before.Value;
        return change.ToString("+0.0;-0.0;0.0") + "%";
    }
}
