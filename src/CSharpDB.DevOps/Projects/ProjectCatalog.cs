using System.Text.Json;
using CSharpDB.Client;
using CSharpDB.Client.Models;
using DbInternalTableRegistry = CSharpDB.Primitives.DbInternalTableRegistry;

namespace CSharpDB.DevOps.Projects;

// Use the same catalog views for direct and remote clients and for checks inside a write transaction.
// Generated storage identities, physical indexes and row counts do not identify a logical schema.
internal sealed record CatalogEntry(string Kind, string Name, string Definition);

internal static class ProjectCatalog
{
    private static readonly string[] Views = ["tables", "columns", "indexes", "foreign_keys", "key_constraints",
        "check_constraints", "views", "triggers"];

    internal static async Task<SqlExecutionResult> Query(ICSharpDbClient db, string sql, string? tx, CancellationToken ct)
    {
        var result = tx is null ? await db.ExecuteSqlAsync(sql, ct) : await db.ExecuteInTransactionAsync(tx, sql, ct);
        if (result.Error is not null) throw new InvalidOperationException($"Database statement failed ({result.ErrorCode}).");
        return result;
    }

    internal static async Task<SqlExecutionResult> ReadQuery(ICSharpDbClient db, string sql, string? tx, CancellationToken ct)
    {
        if (tx is not null) return await Query(db, sql, tx, ct);
        // Ordinary SQL commands and writer sessions initialize client catalog tables. A read cursor
        // bypasses that initialization on the execution host, including for HTTP and gRPC clients.
        var capture = await QueryCapture.Require(db).CaptureQueryAsync(sql, ct);
        return new() { IsQuery = true, ColumnNames = capture.Columns, Rows = capture.Rows.ToList() };
    }

    internal static async Task<CatalogEntry[]> Read(ICSharpDbClient db, string? tx, CancellationToken ct)
    {
        var entries = new List<CatalogEntry>();
        foreach (string view in Views)
        {
            var result = await ReadQuery(db, "SELECT * FROM sys." + view, tx, ct);
            var names = result.ColumnNames ?? throw new InvalidDataException("Incomplete catalog: " + view);
            int table = Array.IndexOf(names, "table_name");
            int indexKind = Array.IndexOf(names, "index_kind");
            if (view == "indexes" && indexKind < 0)
                throw new InvalidDataException("Incomplete catalog: target must expose index kinds for deployment verification.");
            int name = Array.IndexOf(names, view switch { "views" => "view_name", "indexes" => "index_name",
                "triggers" => "trigger_name", _ => "table_name" });
            foreach (var row in result.Rows!)
            {
                if (table >= 0 && DbInternalTableRegistry.IsInternalTable(row[table] as string)) continue;
                if (view == "indexes" && !Equals(row[indexKind], "Sql"))
                    throw new InvalidDataException($"Unsupported index kind for {row[name]}: {row[indexKind]}.");
                var fields = new SortedDictionary<string, object?>(StringComparer.Ordinal);
                for (int i = 0; i < names.Length; i++)
                    if (!names[i].EndsWith("schema_id", StringComparison.Ordinal)
                        && names[i] is not ("supporting_index_name" or "backing_index_name"))
                        fields.Add(names[i], row[i] is string s ? DatabaseProject.Normalize(s) : row[i]);
                entries.Add(new(view, (string)row[name]!, JsonSerializer.Serialize(fields)));
            }
        }
        var unsupported = new List<string>();
        foreach (string view in new[] { "external_tables", "validation_rules" })
        {
            var data = await ReadQuery(db, "SELECT * FROM sys." + view + " LIMIT 1", tx, ct);
            if (data.Rows!.Count > 0) unsupported.Add(view);
        }
        var catalog = await ReadQuery(db, "SELECT table_name FROM sys.internal_tables", tx, ct);
        if (catalog.Rows!.Any(r => (r[0] as string)?.StartsWith("_shard_", StringComparison.OrdinalIgnoreCase) == true))
            unsupported.Add("sharded master catalog");
        if (catalog.Rows!.Any(r => (r[0] as string)?.StartsWith("_col_", StringComparison.OrdinalIgnoreCase) == true))
            unsupported.Add("document collections");
        var featureDefinitions = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
        {
            ["__procedures"] = "stored procedures", ["__saved_queries"] = "saved queries",
            ["__forms"] = "forms", ["__reports"] = "reports", ["__code_modules"] = "code modules",
            ["_etl_pipelines"] = "pipelines", ["__jobs_definitions"] = "jobs",
            ["__privacy_policies"] = "privacy policies", ["__data_model_diagrams"] = "diagrams",
            ["__documentation_annotations"] = "documentation annotations"
        };
        foreach (var row in catalog.Rows!)
            if (row[0] is string tableName && featureDefinitions.TryGetValue(tableName, out string? feature)
                && (await ReadQuery(db, $"SELECT 1 FROM {tableName} LIMIT 1", tx, ct)).Rows!.Count > 0)
                unsupported.Add(feature);
        if (unsupported.Count > 0) throw new InvalidDataException("Incomplete SQL schema coverage: " + string.Join(", ", unsupported));
        return entries.OrderBy(e => e.Kind, StringComparer.Ordinal).ThenBy(e => e.Name, StringComparer.Ordinal)
            .ThenBy(e => e.Definition, StringComparer.Ordinal).ToArray();
    }

    internal static string Digest(CatalogEntry[] entries) => DatabaseProject.Hash(JsonSerializer.Serialize(entries));
    internal static string[] Differences(CatalogEntry[] expected, CatalogEntry[] actual)
    {
        static string Describe(CatalogEntry entry)
        {
            using var definition = JsonDocument.Parse(entry.Definition);
            var fields = definition.RootElement;
            string? detail = entry.Kind switch
            {
                "columns" or "indexes" => fields.GetProperty("column_name").GetString(),
                "foreign_keys" or "check_constraints" or "key_constraints" => fields.GetProperty("constraint_name").GetString(),
                _ => null
            };
            return $"{entry.Kind} {entry.Name}{(detail == null ? "" : "." + detail)} {entry.Definition}";
        }
        return expected.Except(actual).Select(x => "Expected: " + Describe(x))
            .Concat(actual.Except(expected).Select(x => "Found: " + Describe(x))).ToArray();
    }

    internal static async Task Replay(ICSharpDbClient db, ProjectFile file, string? tx, CancellationToken ct)
    {
        foreach (var part in DatabaseProject.Parse(file))
        {
            try { await Query(db, part.Text, tx, ct); }
            catch (InvalidOperationException ex) { throw new InvalidDataException($"{file.Path}:{part.Span.Line}: {ex.Message}", ex); }
        }
    }

    internal static ICSharpDbClient Scratch() => CSharpDbClient.Create(new() { DataSource = ":memory:" });

    // The comparison renderer lists tables by name. A referenced key must already exist
    // when replaying a foreign key that points to another table.
    private static IEnumerable<TableSchema> OrderTables(IReadOnlyList<TableSchema> tables)
    {
        var done = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        var remaining = tables.OrderBy(t => t.TableName, StringComparer.Ordinal).ToList();
        while (remaining.Count > 0)
        {
            int next = remaining.FindIndex(t => t.ForeignKeys.All(k => done.Contains(k.ReferencedTableName)
                || k.ReferencedTableName.Equals(t.TableName, StringComparison.OrdinalIgnoreCase)));
            if (next < 0) throw new InvalidDataException("Cannot replay cyclic or incomplete foreign keys on " +
                string.Join(", ", remaining.Select(t => t.TableName)) + ".");
            var table = remaining[next];
            remaining.RemoveAt(next);
            done.Add(table.TableName);
            yield return table;
        }
    }

    public static async Task Capture(string root, ICSharpDbClient source, CancellationToken ct)
    {
        var project = DatabaseProject.Load(root);
        if (project.Migrations.Length != 0 || DatabaseProject.Parse(project.Baseline).Count != 0)
            throw new InvalidOperationException("Capture a baseline into a newly initialized project.");
        var expected = await Read(source, null, ct);
        var schema = await new ClientSchemaCompareTarget(source, "baseline").LoadSchemaAsync(ct);
        var statements = OrderTables(schema.Tables).Select(SchemaScriptRenderer.RenderCreateTable)
            .Concat(schema.Indexes.OrderBy(i => i.IndexName, StringComparer.Ordinal).Select(SchemaScriptRenderer.RenderCreateIndex))
            .Concat(schema.Views.OrderBy(v => v.Name, StringComparer.Ordinal).Select(SchemaScriptRenderer.RenderCreateView))
            .Concat(schema.Triggers.OrderBy(t => t.TriggerName, StringComparer.Ordinal).Select(SchemaScriptRenderer.RenderCreateTrigger));
        string sql = DatabaseProject.Normalize(string.Join("\n\n", statements)) + "\n";
        await using var scratch = Scratch();
        await Replay(scratch, project.Baseline with { Sql = sql }, null, ct);
        var mismatches = Differences(expected, await Read(scratch, null, ct));
        if (mismatches.Length != 0) throw new InvalidDataException("Baseline replay differs: " + string.Join("; ", mismatches));
        string snapshot = JsonSerializer.Serialize(expected, DatabaseProject.Json) + "\n";
        // Validation always verifies the pair again; a partial write cannot become an adoptable baseline.
        File.WriteAllText(DatabaseProject.SafePath(root, "baseline/schema.json"), snapshot);
        File.WriteAllText(DatabaseProject.SafePath(root, "baseline/schema.sql"), sql);
    }

    internal static async Task<CatalogEntry[]> VerifyBaseline(DatabaseProject project, ICSharpDbClient scratch, CancellationToken ct)
    {
        await Replay(scratch, project.Baseline, null, ct);
        var actual = await Read(scratch, null, ct);
        var expected = JsonSerializer.Deserialize<CatalogEntry[]>(project.Snapshot, DatabaseProject.Json);
        if (expected is null || !actual.SequenceEqual(expected))
            throw new InvalidDataException("The replayed baseline does not match baseline/schema.json.");
        return actual;
    }
}
