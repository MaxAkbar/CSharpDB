using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.RegularExpressions;
using CSharpDB.Client;
using CSharpDB.Primitives;
using CSharpDB.Sql;

namespace CSharpDB.DevOps.Projects;

public sealed record ProjectManifest(int Version, Guid ProjectId, string[] Environments);
public sealed record ProjectFile(long Id, string Path, string Sql, string Hash);
public sealed record DatabaseProject(string Directory, ProjectManifest Manifest, ProjectFile Baseline,
    string Snapshot, ProjectFile[] Migrations, ProjectFile[] Checks, string Digest, IReadOnlyDictionary<string,string> FileHashes)
{
    public const string ManifestName = "csharpdb.project.json";
    public static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web)
    {
        WriteIndented = true, UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow
    };

    public static string Hash(string text) => Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(Normalize(text))));
    internal static string Normalize(string text) => text.ReplaceLineEndings("\n");
    internal static bool ValidName(string value) => Regex.IsMatch(value, @"\A[A-Za-z0-9][A-Za-z0-9_-]{0,79}\z");

    public static void Initialize(string directory, string[] environments)
    {
        var manifest = new ProjectManifest(1, Guid.NewGuid(), environments);
        ValidateManifest(manifest);
        System.IO.Directory.CreateDirectory(directory);
        foreach (string path in new[] { ManifestName, "baseline", "migrations", "checks" })
            if (File.Exists(Path.Combine(directory, path)) || System.IO.Directory.Exists(Path.Combine(directory, path)))
                throw new InvalidOperationException($"Project path already exists: {path}.");
        foreach (string folder in new[] { "baseline", "migrations", "checks" })
            System.IO.Directory.CreateDirectory(Path.Combine(directory, folder));
        WriteNew(Path.Combine(directory, "baseline/schema.sql"), "-- Empty database baseline.\n");
        WriteNew(Path.Combine(directory, "baseline/schema.json"), "[]\n");
        WriteNew(Path.Combine(directory, ManifestName), JsonSerializer.Serialize(manifest, Json) + "\n");
    }

    private static void ValidateManifest(ProjectManifest m)
    {
        if (m.Version != 1 || m.ProjectId == Guid.Empty || m.Environments is not { Length: > 0 }
            || m.Environments.Any(x => string.IsNullOrEmpty(x) || !ValidName(x))
            || m.Environments.Distinct(StringComparer.OrdinalIgnoreCase).Count() != m.Environments.Length)
            throw new InvalidDataException("Expected a v1 manifest, a project GUID and unique environment names.");
    }

    internal static void WriteNew(string path, string text)
    {
        using var stream = new FileStream(path, FileMode.CreateNew, FileAccess.Write, FileShare.None);
        using var writer = new StreamWriter(stream, new UTF8Encoding(false));
        writer.Write(Normalize(text));
    }

    internal static string SafePath(string root, string relative)
    {
        string current = Path.GetFullPath(root);
        foreach (string part in relative.Split('/'))
        {
            if (part is "" or "." or ".." || part.IndexOfAny(Path.GetInvalidFileNameChars()) >= 0)
                throw new InvalidDataException("Invalid project path.");
            current = Path.Combine(current, part);
            if (new FileInfo(current).LinkTarget is not null ||
                (File.Exists(current) || System.IO.Directory.Exists(current)) && (File.GetAttributes(current) & FileAttributes.ReparsePoint) != 0)
                throw new InvalidDataException($"Project paths cannot traverse links: {relative}.");
        }
        return current;
    }

    public static bool IsProjectFile(string path) => path is ManifestName or "baseline/schema.sql" or "baseline/schema.json"
        || Regex.IsMatch(path, @"\A(migrations/[0-9]+-|checks/)[A-Za-z0-9][A-Za-z0-9_-]*\.sql\z");

    public static DatabaseProject Load(string directory)
    {
        directory = Path.GetFullPath(directory);
        var inputs = new SortedDictionary<string, string>(StringComparer.Ordinal);
        string Read(string path)
        {
            string text = Normalize(File.ReadAllText(SafePath(directory, path), new UTF8Encoding(false, true)));
            inputs.Add(path, Hash(text));
            return text;
        }
        string manifestText = Read(ManifestName);
        var manifest = JsonSerializer.Deserialize<ProjectManifest>(manifestText, Json) ?? throw new InvalidDataException("Missing manifest.");
        ValidateManifest(manifest);
        ProjectFile FileAt(long id, string path) => new(id, path, Read(path), inputs[path]);
        var baseline = FileAt(0, "baseline/schema.sql");
        string snapshot = Read("baseline/schema.json");
        baseline = baseline with { Hash = Hash(baseline.Hash + inputs["baseline/schema.json"]) };
        var migrations = new List<ProjectFile>();
        var checks = new List<ProjectFile>();
        foreach (string folder in new[] { "migrations", "checks" })
        {
            string path = SafePath(directory, folder);
            if (!System.IO.Directory.Exists(path)) continue;
            foreach (string entry in System.IO.Directory.EnumerateFileSystemEntries(path).Order(StringComparer.Ordinal))
            {
                string name = Path.GetFileName(entry);
                string relative = folder + "/" + name;
                if (!IsProjectFile(relative)) throw new InvalidDataException($"Unexpected project file: {relative}.");
                if (folder == "checks") checks.Add(FileAt(0, relative));
                else
                {
                    if (!long.TryParse(name.Split('-')[0], NumberStyles.None, CultureInfo.InvariantCulture, out long id) || id <= 0)
                        throw new InvalidDataException($"Invalid migration ID: {relative}.");
                    migrations.Add(FileAt(id, relative));
                }
            }
        }
        if (migrations.Select(m => m.Id).Distinct().Count() != migrations.Count)
            throw new InvalidDataException("Duplicate migration ID.");
        if (checks.Select(m => m.Path).Distinct(StringComparer.OrdinalIgnoreCase).Count() != checks.Count)
            throw new InvalidDataException("Check names must be unique across filesystems.");
        foreach (var file in migrations.Prepend(baseline)) Parse(file);
        foreach (var check in checks) Parse(check, checkOnly: true);
        return new(directory, manifest, baseline, snapshot, migrations.OrderBy(m => m.Id).ToArray(), checks.ToArray(),
            Hash(JsonSerializer.Serialize(inputs)), inputs);
    }

    internal static IReadOnlyList<SqlScriptStatement> Parse(ProjectFile file, bool checkOnly = false)
    {
        if (Regex.IsMatch(file.Sql, @"(?im)^\s*--\s*(CSharpDB-REVIEW|Destructive: target-only|Target-only index|Changed (table|column|index|trigger|view|procedure|foreignkey)|No SQL emitted|Standalone ROWVERSION|Desired source definition)"))
            throw new InvalidDataException($"{file.Path}: resolve the commented comparison operations before deployment.");
        IReadOnlyList<SqlScriptStatement> statements;
        try { statements = SqlScriptParser.Parse(file.Sql); }
        catch (SqlScriptParseException e) { throw new InvalidDataException($"{file.Path}:{e.Span.Line}:{e.Span.Column}: invalid SQL ({e.Rule})."); }
        if ((checkOnly && statements.Count != 1) || (file.Id > 0 && statements.Count == 0))
            throw new InvalidDataException($"{file.Path}: expected {(checkOnly ? "one read query" : "executable migration SQL")}.");
        foreach (var part in statements)
        {
            bool valid = checkOnly ? part.Statement is SelectStatement or CompoundSelectStatement or WithStatement
                : part.Statement is CreateTableStatement { IsTemporary: false } or DropTableStatement { IsTemporary: false }
                or AlterTableStatement or CreateIndexStatement or DropIndexStatement or CreateViewStatement or DropViewStatement
                or CreateTriggerStatement or DropTriggerStatement or InsertStatement or UpdateStatement or DeleteStatement;
            if (file.Path == "baseline/schema.sql")
                valid = part.Statement is CreateTableStatement { IsTemporary: false } or CreateIndexStatement
                    or CreateViewStatement or CreateTriggerStatement or AlterTableStatement;
            if (!valid || new Tokenizer(part.Text).Tokenize().Any(t => t.Type == TokenType.Identifier &&
                (DbInternalTableRegistry.IsInternalTable(t.Value) || DbInternalTableRegistry.IsReservedInternalTableName(t.Value))))
                throw new InvalidDataException($"{file.Path}:{part.Span.Line}: unsupported statement or internal catalog reference.");
        }
        return statements;
    }

    public static void SaveDraft(string directory, string filename, string sql)
    {
        string relative = "migrations/" + filename;
        if (!IsProjectFile(relative)) throw new InvalidDataException("Use a migration name such as 001-create-orders.sql.");
        var project = Load(directory);
        if (!long.TryParse(filename.Split('-')[0], NumberStyles.None, CultureInfo.InvariantCulture, out var id)
            || id <= (project.Migrations.LastOrDefault()?.Id ?? 0))
            throw new InvalidDataException("Choose a positive migration ID greater than the last ID in this checkout.");
        string destination = SafePath(directory, relative);
        System.IO.Directory.CreateDirectory(Path.GetDirectoryName(destination)!);
        if (sql.StartsWith("-- CSharpDB schema compare deployment preview", StringComparison.Ordinal))
            sql = Regex.Replace(sql, @"\A-- CSharpDB schema compare deployment preview\r?\n-- Source:[^\n]*\n-- Target:[^\n]*\n-- Generated UTC:[^\n]*\n", "-- CSharpDB schema compare deployment preview\n");
        WriteNew(destination, sql);
    }
}
