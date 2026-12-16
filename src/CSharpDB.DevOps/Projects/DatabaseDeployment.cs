using System.Globalization;
using System.Net;
using System.Text;
using System.Text.Json;
using CSharpDB.Client;
using CSharpDB.Sql;

namespace CSharpDB.DevOps.Projects;

public sealed record MigrationSummary(long Id, string File, string Hash);
public sealed record CheckOutcome(string File, int Line, string Outcome);
public sealed record DeploymentStep(MigrationSummary Migration, DateTimeOffset Started, DateTimeOffset Finished, string Outcome);
public sealed record DeploymentPlan(Guid Project, string Environment, string Target, string Revision, string Digest,
    bool Clean, bool Adopt, bool Destructive, MigrationSummary[] Applied, MigrationSummary[] Pending,
    string[] Changes, CheckOutcome[] Checks, string[] Blockers, string Approval)
{
    public string TargetLabel { get; init; } = "";
}
public sealed record DeploymentRun(string Id, Guid Project, string Environment, string Revision, string Digest,
    DateTimeOffset Started, DateTimeOffset? Finished, string Outcome, MigrationSummary[] Applied,
    CheckOutcome[] Checks, string? Error)
{
    public DeploymentStep[] Steps { get; init; } = [];
}
public sealed record DeploymentBinding(string Transport, string Address, string? ApiKey = null)
{
    public ICSharpDbClient Open()
    {
        if (Transport.Equals("direct", StringComparison.OrdinalIgnoreCase))
        {
            if (!File.Exists(Address)) throw new FileNotFoundException("Create the target database before planning a deployment.");
            if (Address.EndsWith(".csdbtable", StringComparison.OrdinalIgnoreCase))
                throw new InvalidOperationException("Archives are comparison inputs only.");
            return CSharpDbClient.Create(new() { DataSource = Path.GetFullPath(Address) });
        }
        if (!Enum.TryParse<CSharpDbTransport>(Transport, true, out var protocol) || protocol is not (CSharpDbTransport.Grpc or CSharpDbTransport.Http)
            || !Uri.TryCreate(Address, UriKind.Absolute, out var uri) || uri.Scheme is not ("http" or "https")
            || uri.UserInfo.Length != 0 || uri.Query.Length != 0 || uri.Fragment.Length != 0)
            throw new ArgumentException("Use a database file or an HTTP/gRPC endpoint without embedded credentials.");
        return CSharpDbClient.Create(new() { Transport = protocol, Endpoint = Address, ApiKey = ApiKey });
    }
}

public static class DatabaseDeployment
{
    private const string State = "__deployment_state", HistoryTable = "__deployment_runs", Migrations = "__deployment_migrations";
    private const int LeaseSeconds = 120;
    private static string Q(string s) => "'" + s.Replace("'", "''") + "'";
    private static string J<T>(T value) => JsonSerializer.Serialize(value, DatabaseProject.Json);
    private static MigrationSummary Summary(ProjectFile f) => new(f.Id, f.Path, f.Hash);
    private static async Task<T> Transaction<T>(ICSharpDbClient db, Func<string,Task<T>> action, CancellationToken ct)
    {
        var tx = await db.BeginTransactionAsync(ct);
        try
        {
            T result = await action(tx.TransactionId);
            await db.CommitTransactionAsync(tx.TransactionId, ct);
            return result;
        }
        catch
        {
            try { await db.RollbackTransactionAsync(tx.TransactionId, CancellationToken.None); } catch { /* Commit may have reached the host. */ }
            throw;
        }
    }

    private static async Task<bool> CatalogExists(ICSharpDbClient db, string? tx, CancellationToken ct)
        => (await ProjectCatalog.ReadQuery(db, $"SELECT table_name FROM sys.internal_tables WHERE table_name = '{State}'", tx, ct)).Rows!.Count != 0;

    public static async Task CaptureBaselineAsync(string root, ICSharpDbClient db, CancellationToken ct = default)
        => await ProjectCatalog.Capture(root, db, ct);

    public static async Task ValidateAsync(DatabaseProject project, CancellationToken ct = default)
    {
        await using var scratch = ProjectCatalog.Scratch();
        await ProjectCatalog.VerifyBaseline(project, scratch, ct);
        foreach (var file in project.Migrations) await ProjectCatalog.Replay(scratch, file, null, ct);
    }

    private sealed record Review(DeploymentPlan Plan, Dictionary<long, string> Schemas, string Prior, string Lineage);
    public static Task<DeploymentPlan> PlanAsync(string root, string environment, ICSharpDbClient db, bool adopt = false, CancellationToken ct = default)
        => PlanAsync(DatabaseProject.Load(root), environment, db, adopt, ct);

    public static async Task<DeploymentPlan> PlanAsync(DatabaseProject project, string environment, ICSharpDbClient db, bool adopt = false, CancellationToken ct = default)
        => (await ReviewAsync(project, environment, db, adopt, ct)).Plan;

    private static async Task<string> TargetIdentity(ICSharpDbClient db, string? tx, CancellationToken ct)
    {
        var identities = await ProjectCatalog.ReadQuery(db, "SELECT table_name, schema_id FROM sys.tables ORDER BY table_name", tx, ct);
        string endpoint = db.DataSource;
        if (OperatingSystem.IsWindows() && Path.IsPathFullyQualified(endpoint) && File.Exists(endpoint))
            endpoint += "|" + File.GetCreationTimeUtc(endpoint).Ticks.ToString(CultureInfo.InvariantCulture);
        return DatabaseProject.Hash(endpoint + J(identities.Rows!.Where(row =>
            !CSharpDB.Primitives.DbInternalTableRegistry.IsInternalTable(row[0] as string))));
    }

    private static async Task<string> ReadLineage(ICSharpDbClient db, string? tx, CancellationToken ct)
    {
        var origins = await ProjectCatalog.ReadQuery(db, $"SELECT run_id FROM {Migrations} ORDER BY migration_id", tx, ct);
        return J(origins.Rows);
    }

    private static async Task<Review> ReviewAsync(DatabaseProject project, string environment, ICSharpDbClient db, bool adopt, CancellationToken ct)
    {
        if (!project.Manifest.Environments.Contains(environment, StringComparer.Ordinal))
            throw new ArgumentException("Choose an environment declared by this project.");
        if (db is CSharpDbShardedClient) throw new NotSupportedException("Deploy to an individual database.");
        var revision = await ProjectGit.RevisionAsync(project, ct);
        string target = "";
        var blockers = new List<string>();
        var changes = new List<string>();
        var checks = new List<CheckOutcome>();
        var schemas = new Dictionary<long, string>();
        var applied = new List<MigrationSummary>();
        var pending = new List<MigrationSummary>();
        var files = project.Migrations.Prepend(project.Baseline).ToArray();
        string prior = "", owner = "", lineage = "[]";
        bool destructive = false;
        try
        {
            async Task<CatalogEntry[]> ReadTarget()
            {
                // Existing tables carry persistent identities. Bind the reviewed plan to the instance as
                // well as the endpoint, without including host paths or initializing database metadata.
                target = await TargetIdentity(db, null, ct);
                if (await CatalogExists(db, null, ct))
                {
                    var state = (await ProjectCatalog.ReadQuery(db, $"SELECT project, environment, owner, expires FROM {State}", null, ct)).Rows!.SingleOrDefault();
                    if (state != null)
                    {
                        if ((string)state[0]! != project.Manifest.ProjectId.ToString() || (string)state[1]! != environment)
                            blockers.Add("This target belongs to a different project or environment.");
                        owner = (string)state[2]!;
                        if (owner.Length != 0 && Convert.ToInt64(state[3], CultureInfo.InvariantCulture) > DateTimeOffset.UtcNow.ToUnixTimeSeconds())
                            blockers.Add("A deployment is active on this database.");
                    }
                    applied.AddRange(await AppliedAsync(db, null, ct));
                    lineage = await ReadLineage(db, null, ct);
                }
                return await ProjectCatalog.Read(db, null, ct);
            }
            CatalogEntry[] live = await ReadTarget();
            prior = ProjectCatalog.Digest(live);
            if (applied.Count > files.Length || !applied.SequenceEqual(files.Take(applied.Count).Select(Summary)))
                blockers.Add("Applied history differs from the ordered project prefix. Restore the original migrations and append a forward fix.");
            if (adopt && applied.Count != 0) blockers.Add("A tracked database cannot adopt another baseline.");
            await using var scratch = ProjectCatalog.Scratch();
            CatalogEntry[] before = [];
            CatalogEntry[] expected = [];
            foreach (var file in files)
            {
                var after = file.Id == 0 ? await ProjectCatalog.VerifyBaseline(project, scratch, ct)
                    : await ReplayAndRead(scratch, file, ct);
                schemas.Add(file.Id, ProjectCatalog.Digest(after));
                if (applied.Any(m => m.Id == file.Id) || (adopt && file.Id == 0)) expected = after;
                if (applied.All(m => m.Id != file.Id) && (!adopt || file.Id == 0))
                {
                    pending.Add(Summary(file));
                    if (!adopt)
                    {
                        changes.AddRange(ProjectCatalog.Differences(before, after).Select(c => $"{file.Path}: {c}"));
                        foreach (var part in DatabaseProject.Parse(file))
                        {
                            string? affectedTable = part.Statement switch
                            {
                                InsertStatement insert => insert.TableName,
                                UpdateStatement update => update.TableName,
                                DeleteStatement delete => delete.TableName,
                                _ => null
                            };
                            if (affectedTable != null) changes.Add($"{file.Path}:{part.Span.Line}: data change on {affectedTable}");
                            destructive |= part.Statement is DropTableStatement or DropIndexStatement or DropViewStatement
                                or DropTriggerStatement or AlterTableStatement or DeleteStatement or UpdateStatement;
                        }
                    }
                }
                before = after;
            }
            blockers.AddRange(ProjectCatalog.Differences(expected, live).Select(d => "Drift: " + d));
            if (pending.Count != 0 && !adopt)
            {
                checks.AddRange(await RunChecks(db, project, null, ct));
                if (checks.Any(c => c.Outcome != "Passed")) blockers.Add("One or more SQL prechecks failed.");
            }
        }
        catch (InvalidDataException e) { blockers.Add(e.Message); }
        catch (NotSupportedException) { blockers.Add("Incomplete target analysis. A deployment-capable single database with read-only query capture is required."); }
        catch (Exception e) when (e is not OperationCanceledException)
        { blockers.Add("Target or scratch catalog could not be verified. Check database availability and permissions."); }
        var plan = new DeploymentPlan(project.Manifest.ProjectId, environment, target, revision.Commit, project.Digest,
            revision.Clean, adopt, destructive, applied.ToArray(), pending.ToArray(), changes.ToArray(), checks.ToArray(), blockers.ToArray(), "")
        {
            TargetLabel = Uri.TryCreate(db.DataSource, UriKind.Absolute, out var uri) && !uri.IsFile
                ? uri.GetComponents(UriComponents.SchemeAndServer, UriFormat.UriEscaped) : Path.GetFileName(db.DataSource)
        };
        return new(plan with { Approval = DatabaseProject.Hash(J(plan) + prior + owner + lineage) }, schemas, prior, lineage);
    }

    private static async Task<CatalogEntry[]> ReplayAndRead(ICSharpDbClient db, ProjectFile file, CancellationToken ct)
    {
        await ProjectCatalog.Replay(db, file, null, ct);
        return await ProjectCatalog.Read(db, null, ct);
    }

    private static async Task<CheckOutcome[]> RunChecks(ICSharpDbClient db, DatabaseProject project, string? tx, CancellationToken ct)
    {
        var outcomes = new List<CheckOutcome>();
        foreach (var file in project.Checks)
        {
            var part = DatabaseProject.Parse(file, true).Single();
            string outcome;
            try
            {
                var result = await ProjectCatalog.ReadQuery(db, part.Text, tx, ct);
                outcome = result.IsQuery && result.Rows is { Count: 0 } ? "Passed" : "Returned rows";
            }
            catch (Exception e) when (e is not OperationCanceledException) { outcome = "Query failed"; }
            outcomes.Add(new(file.Path, part.Span.Line, outcome));
        }
        return outcomes.ToArray();
    }

    private static async Task<MigrationSummary[]> AppliedAsync(ICSharpDbClient db, string? tx, CancellationToken ct)
    {
        var r = await ProjectCatalog.ReadQuery(db, $"SELECT migration_id, filename, digest FROM {Migrations} ORDER BY migration_id", tx, ct);
        return r.Rows!.Select(row => new MigrationSummary(Convert.ToInt64(row[0], CultureInfo.InvariantCulture), (string)row[1]!, (string)row[2]!)).ToArray();
    }

    public static async Task<DeploymentRun> ApplyAsync(string root, string environment, ICSharpDbClient db, DeploymentPlan reviewed,
        bool acknowledgeDestructive = false, CancellationToken ct = default)
    {
        var project = DatabaseProject.Load(root);
        var review = await ReviewAsync(project, environment, db, reviewed.Adopt, ct);
        var plan = review.Plan;
        var run = new DeploymentRun(Guid.NewGuid().ToString("N"), plan.Project, environment, plan.Revision, plan.Digest,
            DateTimeOffset.UtcNow, null, "Running", [], plan.Checks, null);
        bool stale = plan.Approval != reviewed.Approval || J(plan) != J(reviewed);
        if (plan.Blockers.Length > 0 || !plan.Clean || stale || plan.Destructive && !acknowledgeDestructive)
        {
            string? blocker = plan.Blockers.FirstOrDefault();
            if (blocker?.StartsWith("Drift:", StringComparison.Ordinal) == true) blocker = "Unexpected schema drift. Review the current plan.";
            return run with { Finished = DateTimeOffset.UtcNow, Outcome = "Blocked", Error = blocker ??
                (!plan.Clean ? "Commit all project files before deployment." : stale
                    ? "The reviewed plan is stale. Plan again." : "Acknowledge destructive operations.") };
        }
        if (plan.Pending.Length == 0) return run with { Finished = DateTimeOffset.UtcNow, Outcome = "Current" };

        bool claimed = false;
        string prior = review.Prior;
        MigrationSummary? attempted = null;
        DateTimeOffset stepStarted = default;
        try
        {
            await Transaction(db, async tx =>
            {
                async Task Execute(string sql) => await ProjectCatalog.Query(db, sql, tx, ct);
                await Execute($"CREATE TABLE IF NOT EXISTS {State} (id INTEGER PRIMARY KEY, project TEXT, environment TEXT, owner TEXT, expires INTEGER)");
                await Execute($"CREATE TABLE IF NOT EXISTS {Migrations} (migration_id INTEGER PRIMARY KEY, filename TEXT, digest TEXT, run_id TEXT)");
                await Execute($"CREATE TABLE IF NOT EXISTS {HistoryTable} (id TEXT PRIMARY KEY, payload TEXT)");
                var state = (await ProjectCatalog.Query(db, $"SELECT project, environment, owner, expires FROM {State} WHERE id = 1", tx, ct)).Rows!.SingleOrDefault();
                var now = DateTimeOffset.UtcNow.ToUnixTimeSeconds();
                if (state == null)
                    await Execute($"INSERT INTO {State} VALUES (1,{Q(plan.Project.ToString())},{Q(environment)},{Q(run.Id)},{now + LeaseSeconds})");
                else
                {
                    if ((string)state[0]! != plan.Project.ToString() || (string)state[1]! != environment ||
                        (string)state[2]! != "" && Convert.ToInt64(state[3], CultureInfo.InvariantCulture) > now)
                        throw new InvalidOperationException("Target is bound elsewhere or a deployment is active.");
                    if (state[2] is string { Length: > 0 } previous)
                    {
                        var interrupted = await ReadRun(db, previous, tx, ct);
                        await Save(db, interrupted with { Outcome = "Interrupted", Finished = DateTimeOffset.UtcNow }, tx, ct);
                    }
                    await Execute($"UPDATE {State} SET owner={Q(run.Id)}, expires={now + LeaseSeconds} WHERE id=1");
                }
                if (await TargetIdentity(db, tx, ct) != plan.Target || await ReadLineage(db, tx, ct) != review.Lineage
                    || !(await AppliedAsync(db, tx, ct)).SequenceEqual(plan.Applied)
                    || ProjectCatalog.Digest(await ProjectCatalog.Read(db, tx, ct)) != prior)
                    throw new InvalidOperationException("Target changed after review. Plan again.");
                await Execute($"INSERT INTO {HistoryTable} VALUES ({Q(run.Id)}, {Q(J(run))})");
                return true;
            }, ct);
            claimed = true;
            foreach (var file in project.Migrations.Prepend(project.Baseline).Where(f => plan.Pending.Any(m => m.Id == f.Id)))
            {
                attempted = Summary(file);
                stepStarted = DateTimeOffset.UtcNow;
                run = await Transaction(db, async tx =>
                {
                    await Fence(db, run.Id, tx, ct);
                    if (ProjectCatalog.Digest(await ProjectCatalog.Read(db, tx, ct)) != prior)
                        throw new InvalidOperationException("Target schema drifted before migration. Plan again.");
                    if (run.Applied.Length == 0 && !plan.Adopt)
                    {
                        var outcomes = await RunChecks(db, project, tx, ct);
                        if (outcomes.Any(c => c.Outcome != "Passed"))
                        {
                            run = run with { Checks = outcomes };
                            throw new InvalidDataException("Prechecks changed since review.");
                        }
                    }
                    if (!plan.Adopt) await ProjectCatalog.Replay(db, file, tx, ct);
                    if (ProjectCatalog.Digest(await ProjectCatalog.Read(db, tx, ct)) != review.Schemas[file.Id])
                        throw new InvalidDataException($"{file.Path}: resulting schema differs from scratch replay.");
                    await ProjectCatalog.Query(db, $"INSERT INTO {Migrations} VALUES ({file.Id},{Q(file.Path)},{Q(file.Hash)},{Q(run.Id)})", tx, ct);
                    var step = new DeploymentStep(attempted, stepStarted, DateTimeOffset.UtcNow, plan.Adopt ? "Adopted" : "Applied");
                    var updated = run with { Applied = [..run.Applied, attempted], Steps = [..run.Steps, step] };
                    if (file.Id == plan.Pending[^1].Id)
                    {
                        updated = updated with { Outcome = "Succeeded", Finished = DateTimeOffset.UtcNow };
                        await ProjectCatalog.Query(db, $"UPDATE {State} SET owner='', expires=0 WHERE id=1", tx, ct);
                    }
                    await Save(db, updated, tx, ct);
                    return updated;
                }, ct);
                prior = review.Schemas[file.Id];
            }
            return run;
        }
        catch (Exception e)
        {
            string error = e is InvalidDataException or InvalidOperationException ? e.Message :
                e is OperationCanceledException ? "Deployment canceled." : "Target connection or transaction failed.";
            if (claimed)
            {
                try { return await Finish(e is OperationCanceledException ? "Canceled" : "Failed", error); }
                catch
                {
                    try
                    {
                        var records = await HistoryAsync(db, plan.Project, environment, CancellationToken.None);
                        var recovered = records.FirstOrDefault(r => r.Id == run.Id);
                        if (recovered?.Finished is not null) return recovered;
                    }
                    catch { /* The host may still be unreachable. */ }
                    return run with { Outcome = "Unknown", Error = "Reconnect and inspect durable history before retrying." };
                }
            }
            return run with { Outcome = "Unconfirmed", Finished = DateTimeOffset.UtcNow, Error = error };
        }

        async Task<DeploymentRun> Finish(string status, string? error)
            => await Transaction(db, async tx =>
            {
                await Fence(db, run.Id, tx, CancellationToken.None);
                var durable = await ReadRun(db, run.Id, tx, CancellationToken.None);
                bool complete = durable.Applied.SequenceEqual(plan.Pending);
                var final = durable with { Outcome = complete ? "Succeeded" : status, Finished = DateTimeOffset.UtcNow,
                    Error = complete ? null : error, Checks = run.Checks };
                if (attempted != null && !durable.Applied.Contains(attempted))
                    final = final with { Steps = [..durable.Steps, new DeploymentStep(attempted, stepStarted, final.Finished.Value, status)] };
                await Save(db, final, tx, CancellationToken.None);
                await ProjectCatalog.Query(db, $"UPDATE {State} SET owner='', expires=0 WHERE id=1", tx, CancellationToken.None);
                return final;
            }, CancellationToken.None);
    }

    private static async Task Fence(ICSharpDbClient db, string id, string tx, CancellationToken ct)
    {
        var r = await ProjectCatalog.Query(db, $"UPDATE {State} SET expires={DateTimeOffset.UtcNow.ToUnixTimeSeconds() + LeaseSeconds} WHERE id=1 AND owner={Q(id)}", tx, ct);
        if (r.RowsAffected != 1) throw new InvalidOperationException("The deployment no longer owns this database.");
    }

    private static async Task<DeploymentRun> ReadRun(ICSharpDbClient db, string id, string tx, CancellationToken ct)
    {
        var result = await ProjectCatalog.Query(db, $"SELECT payload FROM {HistoryTable} WHERE id={Q(id)}", tx, ct);
        return JsonSerializer.Deserialize<DeploymentRun>((string)result.Rows!.Single()[0]!, DatabaseProject.Json)!;
    }
    private static async Task Save(ICSharpDbClient db, DeploymentRun run, string tx, CancellationToken ct)
        => await ProjectCatalog.Query(db, $"UPDATE {HistoryTable} SET payload={Q(J(run))} WHERE id={Q(run.Id)}", tx, ct);

    public static async Task<DeploymentRun[]> HistoryAsync(ICSharpDbClient db, Guid project, string environment, CancellationToken ct = default)
    {
        if (!await CatalogExists(db, null, ct)) return [];
        var r = await ProjectCatalog.ReadQuery(db, $"SELECT payload FROM {HistoryTable}", null, ct);
        return r.Rows!.Select(row => JsonSerializer.Deserialize<DeploymentRun>((string)row[0]!, DatabaseProject.Json)!)
            .Where(x => x.Project == project && x.Environment == environment).OrderByDescending(x => x.Started).ToArray();
    }

    public static string Report(DeploymentRun run, bool html)
    {
        if (!html) return J(run);
        static string E(string? s) => WebUtility.HtmlEncode(s ?? "");
        var doc = new StringBuilder("<!doctype html><html lang=\"en\"><meta charset=\"utf-8\"><title>Deployment report</title><h1>Deployment report</h1>");
        doc.Append($"<p>{E(run.Environment)} · {E(run.Outcome)}</p><dl>");
        foreach (var field in new[] { ("Run", run.Id), ("Project", run.Project.ToString()), ("Revision", run.Revision),
            ("Project digest", run.Digest), ("Started", run.Started.ToString("O")), ("Finished", run.Finished?.ToString("O")) })
            doc.Append($"<dt>{field.Item1}</dt><dd>{E(field.Item2)}</dd>");
        doc.Append($"</dl><p>{E(run.Error)}</p><h2>Committed migrations</h2><ul>");
        foreach (var m in run.Applied) doc.Append($"<li>{E(m.File)} · {E(m.Hash)}</li>");
        doc.Append("</ul><h2>Migration timeline</h2><ul>");
        foreach (var step in run.Steps)
            doc.Append($"<li>{E(step.Migration.File)} · {E(step.Outcome)} · {E(step.Started.ToString("O"))} to {E(step.Finished.ToString("O"))}</li>");
        doc.Append("</ul><h2>Prechecks</h2><ul>");
        foreach (var c in run.Checks) doc.Append($"<li>{E(c.File)} line {c.Line} · {E(c.Outcome)}</li>");
        return doc.Append("</ul></html>").ToString();
    }
}
