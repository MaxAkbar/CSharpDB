using CSharpDB.Client;
using CSharpDB.DevOps.Projects;

namespace CSharpDB.DevOps.Tests;

public sealed class DatabaseProjectTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("csdb-project-").FullName;
    private static CancellationToken Ct => TestContext.Current.CancellationToken;
    private ICSharpDbClient Open(string file) => CSharpDbClient.Create(new() { DataSource = Path.Combine(_dir, file) });

    private async Task Commit(string root)
    {
        await ProjectGit.RunAsync(root, ["add", "--", DatabaseProject.ManifestName, "baseline", "migrations", "checks"], Ct);
        await ProjectGit.RunAsync(root, ["-c","user.name=Local test","-c","user.email=test@localhost","commit","-m","Reviewed scripts"], Ct);
    }

    private async Task<string> Project()
    {
        string root = Path.Combine(_dir, "project");
        DatabaseProject.Initialize(root, ["dev","staging"]);
        await ProjectGit.RunAsync(root, ["init", "-b", "main"], Ct);
        return root;
    }

    [Fact]
    public async Task AdoptPromoteDetectDriftAndProtectHistory()
    {
        string root = await Project();
        await using var dev = Open("dev.db");
        await using var staging = Open("staging.db");
        Assert.Null((await dev.ExecuteSqlAsync("CREATE TABLE orders (id INTEGER PRIMARY KEY, amount INTEGER); INSERT INTO orders VALUES (1,12);", Ct)).Error);
        await DatabaseDeployment.CaptureBaselineAsync(root, dev, Ct);
        DatabaseProject.SaveDraft(root, "010-index.sql", "CREATE INDEX ix_amount ON orders(amount);\n");
        await Commit(root);
        var adopt = await DatabaseDeployment.PlanAsync(root, "dev", dev, true, Ct);
        Assert.Empty(adopt.Blockers);
        Assert.Equal("Succeeded", (await DatabaseDeployment.ApplyAsync(root, "dev", dev, adopt, ct:Ct)).Outcome);
        Assert.Single((await dev.ExecuteSqlAsync("SELECT * FROM orders", Ct)).Rows!);
        foreach (var (env, db) in new[] { ("dev",dev), ("staging",staging) })
        {
            var plan = await DatabaseDeployment.PlanAsync(root, env, db, ct:Ct);
            Assert.Empty(plan.Blockers);
            var run = await DatabaseDeployment.ApplyAsync(root, env, db, plan, ct:Ct);
            Assert.True(run.Outcome == "Succeeded", run.Error);
            Assert.Empty((await DatabaseDeployment.PlanAsync(root, env, db, ct:Ct)).Pending);
        }
        var before = await DatabaseDeployment.PlanAsync(root,"staging",staging,ct:Ct);
        await staging.ExecuteSqlAsync("ALTER TABLE orders ADD COLUMN extra INTEGER",Ct);
        Assert.Equal("Blocked",(await DatabaseDeployment.ApplyAsync(root,"staging",staging,before,ct:Ct)).Outcome);
        var drift = await DatabaseDeployment.PlanAsync(root,"staging",staging,ct:Ct);
        Assert.Contains(drift.Blockers, x => x.Contains("orders"));
        Assert.Throws<InvalidDataException>(() => DatabaseProject.SaveDraft(root, "001-inserted.sql", "CREATE TABLE x (id INTEGER);"));
        await File.WriteAllTextAsync(Path.Combine(root,"migrations/001-inserted.sql"), "CREATE TABLE x (id INTEGER);", Ct);
        Assert.Contains((await DatabaseDeployment.PlanAsync(root,"dev",dev,ct:Ct)).Blockers, x => x.Contains("prefix"));
    }

    [Fact]
    public async Task FailedMigrationRollsBackWithDurablePartialHistory()
    {
        string root = await Project();
        await using var db = Open("target.db");
        await db.ExecuteSqlAsync("CREATE TABLE items (id INTEGER PRIMARY KEY); INSERT INTO items VALUES (1)",Ct);
        await DatabaseDeployment.CaptureBaselineAsync(root,db,Ct);
        DatabaseProject.SaveDraft(root,"001-good.sql","CREATE TABLE good (v INTEGER)");
        DatabaseProject.SaveDraft(root,"002-fail.sql","CREATE TABLE transient (v INTEGER); INSERT INTO items VALUES (2); INSERT INTO items VALUES (1);");
        await Commit(root);
        var adopt = await DatabaseDeployment.PlanAsync(root,"dev",db,true,Ct);
        Assert.Equal("Succeeded",(await DatabaseDeployment.ApplyAsync(root,"dev",db,adopt,ct:Ct)).Outcome);
        var plan = await DatabaseDeployment.PlanAsync(root,"dev",db,ct:Ct);
        var run = await DatabaseDeployment.ApplyAsync(root,"dev",db,plan,ct:Ct);
        Assert.True(run.Outcome=="Failed",run.Error);
        Assert.Equal(1,Assert.Single(run.Applied).Id);
        Assert.Equal(new[] { "Applied", "Failed" }, run.Steps.Select(step => step.Outcome));
        Assert.DoesNotContain("transient",await db.GetTableNamesAsync(Ct));
        Assert.Single((await db.ExecuteSqlAsync("SELECT id FROM items", Ct)).Rows!);
        Assert.Equal(run.Id,(await DatabaseDeployment.HistoryAsync(db,plan.Project,"dev",Ct))[0].Id);
    }

    [Fact]
    public async Task NormalizeValidateAndCheckReadOnly()
    {
        string root = await Project();
        DatabaseProject.SaveDraft(root, "1-create.sql","CREATE TABLE t (id INTEGER);\n");
        string path = Path.Combine(root, "migrations/1-create.sql");
        string digest = DatabaseProject.Load(root).Digest;
        await File.WriteAllTextAsync(path,"CREATE TABLE t (id INTEGER);\r\n",Ct);
        Assert.Equal(digest,DatabaseProject.Load(root).Digest);
        await File.WriteAllTextAsync(Path.Combine(root,"checks/data.sql"),"SELECT 'private-result-value' AS value;",Ct);
        await Commit(root);
        foreach (string autocrlf in new[] { "true", "false" })
        {
            string clone = Path.Combine(_dir, "checkout-" + autocrlf);
            await ProjectGit.RunAsync(_dir, ["clone", "--config", "core.autocrlf=" + autocrlf, root, clone], Ct);
            var checkout = DatabaseProject.Load(clone);
            Assert.Equal(DatabaseProject.Load(root).Digest, checkout.Digest);
            Assert.True((await ProjectGit.RevisionAsync(checkout, Ct)).Clean);
        }
        await using var db = Open("test.db");
        var reader = QueryCapture.Require(db);
        var catalogBefore = await reader.CaptureQueryAsync("SELECT table_name FROM sys.internal_tables ORDER BY table_name", Ct);
        var plan = await DatabaseDeployment.PlanAsync(root,"dev",db,ct:Ct);
        Assert.Contains(plan.Blockers, x=>x.Contains("prechecks"));
        Assert.DoesNotContain("private-result-value",System.Text.Json.JsonSerializer.Serialize(plan));
        var catalogAfter = await reader.CaptureQueryAsync("SELECT table_name FROM sys.internal_tables ORDER BY table_name", Ct);
        Assert.Equal(catalogBefore.Rows.Select(row=>row[0]), catalogAfter.Rows.Select(row=>row[0]));
        await File.WriteAllTextAsync(Path.Combine(root,"checks/data.sql"),"DELETE FROM t",Ct);
        Assert.Throws<InvalidDataException>(()=>DatabaseProject.Load(root));
    }

    [Fact]
    public async Task ConcurrentAttemptsDirtyCheckoutAndChangedChecksCannotDoubleExecute()
    {
        string root = await Project();
        DatabaseProject.SaveDraft(root,"1-start.sql","CREATE TABLE events (id INTEGER PRIMARY KEY); INSERT INTO events VALUES (1)");
        await Commit(root);
        await using var target = Open("data.db");
        var plan = await DatabaseDeployment.PlanAsync(root,"dev",target,ct:Ct);
        var modified = plan with { Pending = [] };
        Assert.Equal("Blocked", (await DatabaseDeployment.ApplyAsync(root, "dev", target, modified, ct: Ct)).Outcome);
        var runs = await Task.WhenAll(Enumerable.Range(0,2).Select(_ => DatabaseDeployment.ApplyAsync(root,"dev",target,plan,ct:Ct)));
        Assert.Single(runs, x => x.Outcome == "Succeeded");
        Assert.Single((await target.ExecuteSqlAsync("SELECT id FROM events",Ct)).Rows!);
        DatabaseProject.SaveDraft(root,"2-after.sql","CREATE TABLE later (id INTEGER)");
        var dirty = await DatabaseDeployment.PlanAsync(root,"dev",target,ct:Ct);
        Assert.False(dirty.Clean);
        Assert.Equal("Blocked",(await DatabaseDeployment.ApplyAsync(root,"dev",target,dirty,ct:Ct)).Outcome);
        await File.WriteAllTextAsync(Path.Combine(root,"checks/events.sql"),"SELECT id FROM events WHERE id < 0",Ct);
        await Commit(root);
        var checkedPlan = await DatabaseDeployment.PlanAsync(root,"dev",target,ct:Ct);
        Assert.Empty(checkedPlan.Blockers);
        await target.ExecuteSqlAsync("INSERT INTO events VALUES (-1)",Ct);
        Assert.Equal("Blocked",(await DatabaseDeployment.ApplyAsync(root,"dev",target,checkedPlan,ct:Ct)).Outcome);
        Assert.DoesNotContain("later",await target.GetTableNamesAsync(Ct));
        await File.AppendAllTextAsync(Path.Combine(root,"migrations/1-start.sql"),"; -- edited",Ct);
        Assert.Contains((await DatabaseDeployment.PlanAsync(root,"dev",target,ct:Ct)).Blockers,b=>b.Contains("prefix"));
    }

    [Fact]
    public async Task LostAcknowledgementReconcilesCommittedRowsAndRetryIsANoop()
    {
        string root = await Project();
        DatabaseProject.SaveDraft(root,"1-proof.sql","CREATE TABLE proof (id INTEGER); INSERT INTO proof VALUES (1)");
        await Commit(root);
        await using var target = Open("data.db");
        var proxy = System.Reflection.DispatchProxy.Create<ICapturingClient, LostCommit>();
        ((LostCommit)(object)proxy).Target = target;
        var plan = await DatabaseDeployment.PlanAsync(root,"dev",proxy,ct:Ct);
        var run = await DatabaseDeployment.ApplyAsync(root,"dev",proxy,plan,ct:Ct);
        Assert.Equal("Succeeded",run.Outcome);
        Assert.True(((LostCommit)(object)proxy).Dropped);
        Assert.Single((await target.ExecuteSqlAsync("SELECT * FROM proof",Ct)).Rows!);
        var retry = await DatabaseDeployment.PlanAsync(root,"dev",target,ct:Ct);
        Assert.Equal("Current",(await DatabaseDeployment.ApplyAsync(root,"dev",target,retry,ct:Ct)).Outcome);
    }

    public interface ICapturingClient : ICSharpDbClient, ICSharpDbQueryCaptureClient { }

    public class LostCommit : System.Reflection.DispatchProxy
    {
        public ICSharpDbClient Target { get; set; } = null!;
        private bool _armed;
        public bool Dropped { get; private set; }
        protected override object? Invoke(System.Reflection.MethodInfo? method, object?[]? args)
        {
            if (method!.Name == nameof(ICSharpDbClient.ExecuteInTransactionAsync) && args![1] is string sql
                && sql.StartsWith("INSERT INTO __deployment_migrations VALUES (1,",StringComparison.Ordinal)) _armed = true;
            var result = method.Invoke(Target,args);
            if (!Dropped && _armed && method.Name == nameof(ICSharpDbClient.CommitTransactionAsync))
            {
                Dropped = true;
                return Lose((Task)result!);
            }
            return result;
        }
        private static async Task Lose(Task commit) { await commit; throw new IOException("Lost commit acknowledgement."); }
    }

    [Fact]
    public async Task VerifiedBaselineReplaysParentKeysBeforeAlphabeticallyEarlierChildren()
    {
        string root = await Project();
        await using var source = Open("source.db");
        Assert.Null((await source.ExecuteSqlAsync("CREATE TABLE zparent (id INTEGER PRIMARY KEY); CREATE TABLE achild (id INTEGER PRIMARY KEY, parent INTEGER REFERENCES zparent(id));", Ct)).Error);
        await DatabaseDeployment.CaptureBaselineAsync(root, source, Ct);
        await DatabaseDeployment.ValidateAsync(DatabaseProject.Load(root), Ct);
    }

    [Fact]
    public async Task DesktopGitStagesSelectedFilesAndRefusesUnrelatedStagedChanges()
    {
        string root = await Project();
        await Commit(root);
        await ProjectGit.WorkspaceAsync(root, "branch", "migration/orders", Ct);
        DatabaseProject.SaveDraft(root, "1-orders.sql", "CREATE TABLE orders (id INTEGER)");
        Assert.Contains("CREATE TABLE orders", await ProjectGit.WorkspaceAsync(root, "diff", "", Ct));
        await ProjectGit.WorkspaceAsync(root, "stage", "migrations/1-orders.sql", Ct);
        await File.WriteAllTextAsync(Path.Combine(root, "unrelated.txt"), "another task", Ct);
        await ProjectGit.RunAsync(root, ["add", "unrelated.txt"], Ct);
        await Assert.ThrowsAsync<InvalidOperationException>(() => ProjectGit.WorkspaceAsync(root, "commit", "Add orders", Ct));
        Assert.Contains("unrelated.txt", await ProjectGit.RunAsync(root, ["diff","--cached","--name-only"],Ct));
    }

    [Fact]
    public async Task BaselineRefusesUncoveredObjectsAndPreservesEfHistory()
    {
        string root = await Project();
        await using var target = Open("existing.db");
        await target.ExecuteSqlAsync("CREATE TABLE items (id INTEGER); CREATE TABLE __EFMigrationsHistory (MigrationId TEXT PRIMARY KEY); INSERT INTO __EFMigrationsHistory VALUES ('keep');",Ct);
        await DatabaseDeployment.CaptureBaselineAsync(root,target,Ct);
        await Commit(root);
        var plan = await DatabaseDeployment.PlanAsync(root,"dev",target,true,Ct);
        Assert.Equal("Succeeded",(await DatabaseDeployment.ApplyAsync(root,"dev",target,plan,ct:Ct)).Outcome);
        Assert.Equal("keep",(await target.ExecuteSqlAsync("SELECT MigrationId FROM __EFMigrationsHistory",Ct)).Rows!.Single()[0]);
        await target.CreateProcedureAsync(new() { Name = "uncaptured", BodySql = "SELECT 1" }, Ct);
        Assert.Contains((await DatabaseDeployment.PlanAsync(root,"dev",target,ct:Ct)).Blockers,b=>b.Contains("stored procedures"));
    }

    public void Dispose()
    {
        foreach (string file in Directory.EnumerateFiles(_dir, "*", SearchOption.AllDirectories))
            File.SetAttributes(file, FileAttributes.Normal);
        Directory.Delete(_dir,true);
    }
}
