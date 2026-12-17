using CSharpDB.Primitives;

namespace CSharpDB.DevOps;

public sealed record RenamePreview(string Sql, IReadOnlyList<ColumnImpactFinding> Findings, bool Complete);

public static class RenamePreviewService
{
    public static RenamePreview Preview(DefinitionAnalysis analysis, string table, string? column, string name)
    {
        var definitions = analysis.Catalog.Definitions;
        var target = definitions.SingleOrDefault(x => x.Kind == "Table" && Same(x.Name, table))
            ?? throw new ArgumentException("Choose an existing table.");
        if (DbInternalTableRegistry.IsInternalTable(target.Name) || target.Name.StartsWith("sys.", StringComparison.OrdinalIgnoreCase))
            throw new ArgumentException("Choose a user table.");
        string quoted = SqlIdentifierRules.Quote(name);
        string prefix = "ALTER TABLE " + SqlIdentifierRules.Quote(target.Name) + " RENAME ";
        if (column is not null)
        {
            if (analysis.OutputColumns.GetValueOrDefault(target.Id, []).Any(x => Same(x, name)))
                throw new ArgumentException("A column already has that name.");
            var impact = ColumnImpactService.Assess(analysis, table, column, ColumnChangeKind.Rename);
            return new(prefix + "COLUMN " + SqlIdentifierRules.Quote(column) + " TO " + quoted + ";", impact.Findings, impact.CoverageComplete);
        }
        if (definitions.Any(x => x.Kind is "Table" or "View" or "External table" && Same(x.Name, name))
            || DbInternalTableRegistry.IsInternalTable(name) || DbInternalTableRegistry.IsReservedInternalTableName(name) || name.StartsWith("sys.", StringComparison.OrdinalIgnoreCase))
            throw new ArgumentException("That table name is reserved or already in use.");

        var byId = definitions.ToDictionary(x => x.Id);
        var incoming = analysis.Dependencies.ToLookup(x => x.TargetId);
        var queue = new Queue<(string Id, List<DefinitionDependency> Path, bool ViewsOnly)>();
        queue.Enqueue((target.Id, [], true));
        var visited = new HashSet<(string, bool, bool)>();
        var findings = new List<ColumnImpactFinding>();
        while (queue.TryDequeue(out var item))
        {
            bool possible = item.Path.Any(p => p.Confidence == DependencyConfidence.Possible);
            if (!visited.Add((item.Id, item.ViewsOnly, possible))) continue;
            foreach (var edge in incoming[item.Id])
            {
                var source = byId[edge.SourceId];
                List<DefinitionDependency> path = [..item.Path, edge];
                bool uncertain = possible || edge.Confidence == DependencyConfidence.Possible;
                bool usage = edge.Relationship == DependencyRelationshipKind.Usage;
                bool viewsOnly = item.ViewsOnly && source.Kind == "View";
                bool blocked = usage && !uncertain && (viewsOnly || item.Id == target.Id && source.Kind is "Trigger" or "Validation rule");
                var category = blocked ? ColumnImpactCategory.EngineRestriction
                    : uncertain || !usage ? ColumnImpactCategory.NeedsReview
                    : path.Count == 1 ? ColumnImpactCategory.ConfirmedUsage : ColumnImpactCategory.IndirectEffects;
                findings.Add(new(source.Id, category, blocked ? "This dependency blocks the table rename." : edge.Usage, path, edge.Location));
                if (usage) queue.Enqueue((source.Id, path, viewsOnly));
            }
        }
        findings.AddRange(analysis.Diagnostics.Select(x => new ColumnImpactFinding(x.ObjectId, ColumnImpactCategory.NeedsReview, x.Message, [], x.Location)));
        findings.AddRange(analysis.Catalog.Diagnostics.Select(x => new ColumnImpactFinding("", ColumnImpactCategory.NeedsReview, x.Message, [], x.Source)));
        return new(prefix + "TO " + quoted + ";", findings.DistinctBy(f => (f.ObjectId,f.Category,f.Location,f.Reason)).ToArray(),
            analysis.Diagnostics.Count == 0 && analysis.Catalog.Diagnostics.Count == 0);
    }

    private static bool Same(string a, string b) => string.Equals(a,b,StringComparison.OrdinalIgnoreCase);
}
