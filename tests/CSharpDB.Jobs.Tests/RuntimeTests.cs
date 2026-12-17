using System.Text.Json;
using System.Reflection;
using CSharpDB.Client;
using CSharpDB.Client.Jobs;
using CSharpDB.Client.Pipelines;
using CSharpDB.Engine;
using CSharpDB.Pipelines.Models;

namespace CSharpDB.Jobs.Tests;

public sealed class RuntimeTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task SqlRun_ResolvesLatestAtDispatch_AndFreezesSource_NoRowsInHistory()
    {
        await using var f = await Fixture.Create();
        var job = await f.Runtime.SaveJobAsync(f.Job(), Ct);
        Assert.False(job.Enabled);
        await Assert.ThrowsAsync<InvalidOperationException>(() => f.Runtime.RunJobNowAsync(job.Id, "first", Ct));
        await f.Runtime.SetJobsActivationAsync(true, Ct);
        var queued = await f.Runtime.RunJobNowAsync(job.Id, "first", Ct);
        await f.Client.UpsertSavedQueryAsync("task", "INSERT INTO output VALUES (2);", Ct);
        await f.Runtime.TickAsync(Ct);
        var run = await f.Finished(queued.Id);
        Assert.Equal(JobRunStatus.Succeeded, run.Status);
        Assert.Equal((await f.Client.GetSavedQueryAsync("task", Ct))!.SqlText, run.SourceSnapshot);
        Assert.NotNull(run.SourceSha256);
        Assert.Equal(1, run.RowsAffected);
        var result = await f.Client.ExecuteSqlAsync("SELECT n FROM output", Ct);
        Assert.Equal(2L, Convert.ToInt64(Assert.Single(result.Rows!)[0]));
        Assert.Equal(run.Id, (await f.Runtime.RunJobNowAsync(job.Id, "first", Ct)).Id);
        Assert.DoesNotContain(await f.Client.GetTableNamesAsync(Ct), name => name.StartsWith("__jobs_"));
    }

    [Theory]
    [InlineData(JobMisfirePolicy.Skip, JobRunStatus.Skipped)]
    [InlineData(JobMisfirePolicy.CatchUpOnce, JobRunStatus.Succeeded)]
    public async Task Downtime_IsCoalesced_AndNextOccurrenceAdvances(JobMisfirePolicy policy, JobRunStatus status)
    {
        await using var f = await Fixture.Create();
        var job = await f.Runtime.SaveJobAsync(f.Job() with { MisfirePolicy = policy }, Ct);
        await f.Runtime.SetJobsActivationAsync(true, Ct);
        await f.Runtime.SetJobEnabledAsync(job.Id, true, Ct);
        f.Clock.Utc = f.Clock.Utc.AddDays(30);
        await f.Runtime.TickAsync(Ct);
        await f.Idle();
        var runs = await f.Runtime.GetJobRunsAsync(job.Id, ct: Ct);
        Assert.True(runs.Items.Count <= 2);
        Assert.Contains(runs.Items, r => r.Status == status);
        Assert.Equal(policy == JobMisfirePolicy.Skip ? 0 : 1, runs.Items.Count(r => r.Status == JobRunStatus.Succeeded));
        Assert.True((await f.Runtime.ListJobsAsync(ct: Ct)).Single().NextRunUtc > f.Clock.Utc);
        await f.Runtime.TickAsync(Ct);
        Assert.Equal(runs.Total, (await f.Runtime.GetJobRunsAsync(job.Id, ct: Ct)).Total);
    }

    [Fact]
    public async Task Restart_ResumesQueued_MarksRunningInterrupted_AndRetainsHostActivation()
    {
        await using var f = await Fixture.Create();
        var job = await f.Runtime.SaveJobAsync(f.Job(), Ct);
        await f.Runtime.SetJobsActivationAsync(true, Ct);
        var queued = await f.Runtime.RunJobNowAsync(job.Id, "queued", Ct);
        await f.Runtime.DisposeAsync();
        var interrupted = queued with { Id = "crash-run", Status = JobRunStatus.Running, RequestKey = "old" };
        string json = JsonSerializer.Serialize(interrupted, new JsonSerializerOptions(JsonSerializerDefaults.Web)).Replace("'", "''");
        Assert.Null((await f.Client.ExecuteSqlAsync($"INSERT INTO __jobs_runs VALUES ('crash-run', '{job.Id}', '{json}')", Ct)).Error);
        f.Restart();
        Assert.True((await f.Runtime.GetJobsStatusAsync(Ct)).Activated);
        Assert.Equal(JobRunStatus.Interrupted, (await f.Runtime.GetJobRunsAsync(ct: Ct)).Items.Single(r => r.Id == "crash-run").Status);
        await f.Runtime.TickAsync(Ct);
        Assert.Equal(JobRunStatus.Succeeded, (await f.Finished(queued.Id)).Status);
        Assert.Single((await f.Client.ExecuteSqlAsync("SELECT * FROM output", Ct)).Rows!);
    }

    [Fact]
    public async Task DifferentHost_DoesNotInheritActivation_AndSecondOwnerIsRefused()
    {
        await using var f = await Fixture.Create();
        await f.Runtime.SetJobsActivationAsync(true, Ct);
        await using var other = new JobsRuntime(f.Client, f.Path, "other", activationDirectory: f.Activation);
        Assert.False((await other.GetJobsStatusAsync(Ct)).Ready);
        await f.Runtime.DisposeAsync();
        var status = await other.GetJobsStatusAsync(Ct);
        Assert.True(status.Ready);
        Assert.False(status.Activated);
    }

    [Fact]
    public async Task DisableCancelsQueue_ArchiveRetainsHistory_AndManualKeysAreIdempotent()
    {
        await using var f = await Fixture.Create();
        var job = await f.Runtime.SaveJobAsync(f.Job(), Ct);
        await f.Runtime.SetJobsActivationAsync(true, Ct);
        var run = await f.Runtime.RunJobNowAsync(job.Id, "same", Ct);
        Assert.Equal(run.Id, (await f.Runtime.RunJobNowAsync(job.Id, "same", Ct)).Id);
        await Assert.ThrowsAsync<InvalidOperationException>(() => f.Runtime.RunJobNowAsync(job.Id, "different", Ct));
        await f.Runtime.SetJobEnabledAsync(job.Id, false, Ct);
        Assert.Equal(JobRunStatus.Canceled, (await f.Runtime.GetJobRunsAsync(ct: Ct)).Items.Single().Status);
        await f.Runtime.ArchiveJobAsync(job.Id, Ct);
        Assert.Empty(await f.Runtime.ListJobsAsync(ct: Ct));
        Assert.Single(await f.Runtime.ListJobsAsync(true, Ct));
        Assert.Single((await f.Runtime.GetJobRunsAsync(ct: Ct)).Items);
    }

    [Fact]
    public async Task MissingSource_FailsWithoutReplayingSnapshot()
    {
        await using var f = await Fixture.Create();
        var job = await f.Runtime.SaveJobAsync(f.Job(), Ct);
        await f.Runtime.SetJobsActivationAsync(true, Ct);
        var run = await f.Runtime.RunJobNowAsync(job.Id, "run", Ct);
        await f.Client.DeleteSavedQueryAsync("task", Ct);
        await f.Runtime.TickAsync(Ct);
        Assert.Equal(JobRunStatus.Failed, (await f.Finished(run.Id)).Status);
        Assert.Empty((await f.Client.ExecuteSqlAsync("SELECT * FROM output", Ct)).Rows!);
    }

    [Fact]
    public async Task Backup_UsesUniquePaths_WithManifest_AndNeverDeletesPriorBackup()
    {
        await using var f = await Fixture.Create();
        var job = await f.Runtime.SaveJobAsync(f.Job() with { Kind = JobKind.Backup, BackupDirectory = f.Directory }, Ct);
        await f.Runtime.SetJobsActivationAsync(true, Ct);
        var first = await f.Runtime.RunJobNowAsync(job.Id, "one", Ct);
        await f.Runtime.TickAsync(Ct);
        first = await f.Finished(first.Id);
        Assert.Equal(JobRunStatus.Succeeded, first.Status);
        Assert.True(File.Exists(first.BackupPath)); Assert.True(File.Exists(first.ManifestPath));
        var second = await f.Runtime.RunJobNowAsync(job.Id, "two", Ct);
        await f.Runtime.TickAsync(Ct);
        second = await f.Finished(second.Id);
        Assert.NotEqual(first.BackupPath, second.BackupPath);
        Assert.True(File.Exists(first.BackupPath));
        f.Clock.Utc = f.Clock.Utc.AddDays(100);
        await f.Runtime.TickAsync(Ct);
        Assert.Empty((await f.Runtime.GetJobRunsAsync(ct: Ct)).Items);
        Assert.True(File.Exists(first.BackupPath));
    }

    [Fact]
    public async Task Pipeline_UsesLatestRevision_AndLinksRun()
    {
        await using var f = await Fixture.Create();
        await f.Client.ExecuteSqlAsync("CREATE TABLE source (n INTEGER); INSERT INTO source VALUES (7);", Ct);
        var catalog = new CSharpDbPipelineCatalogClient(f.Client);
        PipelinePackageDefinition Package(string description) => new() { Name = "copy", Version = "1", Description = description,
            Source = new() { Kind = PipelineSourceKind.CSharpDbTable, TableName = "source" },
            Destination = new() { Kind = PipelineDestinationKind.CSharpDbTable, TableName = "output" } };
        await catalog.SavePipelineAsync(Package("first"), ct: Ct);
        var job = await f.Runtime.SaveJobAsync(f.Job() with { Kind = JobKind.Pipeline, SourceName = "copy" }, Ct);
        await f.Runtime.SetJobsActivationAsync(true, Ct);
        var run = await f.Runtime.RunJobNowAsync(job.Id, "run", Ct);
        await catalog.SavePipelineAsync(Package("second"), ct: Ct);
        await f.Runtime.TickAsync(Ct);
        run = await f.Finished(run.Id);
        Assert.Equal(JobRunStatus.Succeeded, run.Status);
        Assert.Equal(2, run.SourceRevision);
        Assert.Contains("second", run.SourceSnapshot);
        Assert.NotNull(await catalog.GetRunAsync(run.PipelineRunId!, Ct));
    }

    [Fact]
    public async Task Cancellation_DoesNotReleaseSlotUntilActionStops_AndShutdownDrains()
    {
        var blocker = new BlockingExecutor();
        await using var f = await Fixture.Create(blocker);
        var one = await f.Runtime.SaveJobAsync(f.Job(), Ct);
        var two = await f.Runtime.SaveJobAsync(f.Job() with { Name = "second" }, Ct);
        await f.Runtime.SetJobsActivationAsync(true, Ct);
        var run = await f.Runtime.RunJobNowAsync(one.Id, "one", Ct);
        await f.Runtime.TickAsync(Ct);
        await blocker.Started.Task.WaitAsync(TimeSpan.FromSeconds(5), Ct);
        await f.Runtime.RunJobNowAsync(two.Id, "two", Ct);
        await f.Runtime.CancelJobRunAsync(run.Id, Ct);
        await f.Runtime.TickAsync(Ct);
        Assert.Equal(1, blocker.Executions);
        var stop = f.Runtime.DisposeAsync().AsTask();
        Assert.False(stop.IsCompleted);
        blocker.Release.SetResult();
        await stop.WaitAsync(TimeSpan.FromSeconds(5), Ct);
        f.Restart();
        Assert.Equal(JobRunStatus.Canceled, (await f.Runtime.GetJobRunsAsync(one.Id, ct: Ct)).Items.Single().Status);
        Assert.Equal(JobRunStatus.Queued, (await f.Runtime.GetJobRunsAsync(two.Id, ct: Ct)).Items.Single().Status);
    }

    [Fact]
    public async Task FailedClaimCommit_RollsBackOccurrenceAndSchedule_ThenDispatchesOnlyOnce()
    {
        await using var f = await Fixture.Create();
        await f.Runtime.DisposeAsync();
        var proxyClient = DispatchProxy.Create<ICSharpDbClient, FaultClient>();
        var proxy = (FaultClient)(object)proxyClient; proxy.Inner = f.Client;
        await using var runtime = new JobsRuntime(proxyClient, f.Path, "test", timeProvider: f.Clock, activationDirectory: f.Activation);
        var job = await runtime.SaveJobAsync(f.Job(), Ct);
        await runtime.SetJobsActivationAsync(true, Ct);
        await runtime.SetJobEnabledAsync(job.Id, true, Ct);
        var due = (await runtime.ListJobsAsync(ct: Ct)).Single().NextRunUtc;
        proxy.FailCommit = true;
        await runtime.TickAsync(Ct);
        Assert.Empty((await runtime.GetJobRunsAsync(ct: Ct)).Items);
        Assert.Equal(due, (await runtime.ListJobsAsync(ct: Ct)).Single().NextRunUtc);
        await runtime.TickAsync(Ct);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        while ((await runtime.GetJobsStatusAsync(deadline.Token)).ActiveRunId is not null) await Task.Delay(10, deadline.Token);
        await runtime.TickAsync(Ct);
        Assert.Single((await runtime.GetJobRunsAsync(ct: Ct)).Items);
        Assert.Single((await f.Client.ExecuteSqlAsync("SELECT * FROM output", Ct)).Rows!);
    }

    [Fact]
    public async Task ConcurrentManualRequests_ClaimOneOccurrence_AndStaleEditsFail()
    {
        await using var f = await Fixture.Create();
        var job = await f.Runtime.SaveJobAsync(f.Job(), Ct);
        await f.Runtime.SetJobsActivationAsync(true, Ct);
        var runs = await Task.WhenAll(Enumerable.Range(0, 20).Select(_ => f.Runtime.RunJobNowAsync(job.Id, "one-request", Ct)));
        Assert.Single(runs.Select(r => r.Id).Distinct());
        var revised = await f.Runtime.SaveJobAsync(job with { Name = "renamed" }, Ct);
        Assert.Equal(job.Revision + 1, revised.Revision);
        await Assert.ThrowsAsync<InvalidOperationException>(() => f.Runtime.SaveJobAsync(job, Ct));
    }

    [Fact]
    public async Task BusyOccurrence_IsSkipped_WithoutBuildingAnUnboundedQueue()
    {
        var blocker = new BlockingExecutor();
        await using var f = await Fixture.Create(blocker);
        var job = await f.Runtime.SaveJobAsync(f.Job(), Ct);
        await f.Runtime.SetJobsActivationAsync(true, Ct);
        await f.Runtime.SetJobEnabledAsync(job.Id, true, Ct);
        await f.Runtime.TickAsync(Ct);
        await blocker.Started.Task.WaitAsync(TimeSpan.FromSeconds(5), Ct);
        f.Clock.Utc = f.Clock.Utc.AddHours(10);
        await f.Runtime.TickAsync(Ct);
        Assert.Equal(0, (await f.Runtime.GetJobsStatusAsync(Ct)).QueueDepth);
        Assert.Single((await f.Runtime.GetJobRunsAsync(ct: Ct)).Items, r => r.Status == JobRunStatus.Skipped);
        blocker.Release.SetResult();
        await f.Idle();
    }

    [Fact]
    public async Task Timeout_RetainsSlotUntilNonCooperativeActionStops()
    {
        var blocker = new BlockingExecutor();
        await using var f = await Fixture.Create(blocker);
        var job = await f.Runtime.SaveJobAsync(f.Job() with { TimeoutMinutes = 1 }, Ct);
        await f.Runtime.SetJobsActivationAsync(true, Ct);
        var run = await f.Runtime.RunJobNowAsync(job.Id, "timeout", Ct);
        await f.Runtime.TickAsync(Ct);
        await blocker.Started.Task.WaitAsync(TimeSpan.FromSeconds(5), Ct);
        f.Clock.FireTimers();
        Assert.Equal(run.Id, (await f.Runtime.GetJobsStatusAsync(Ct)).ActiveRunId);
        blocker.Release.SetResult();
        Assert.Equal(JobRunStatus.TimedOut, (await f.Finished(run.Id)).Status);
    }

    [Fact]
    public async Task Validation_RejectsMissingCallbacksAndHostPaths()
    {
        await using var f = await Fixture.Create();
        Assert.False((await f.Runtime.ValidateJobAsync(f.Job() with { Kind = JobKind.Backup, BackupDirectory = "relative" }, Ct)).IsValid);
        await new CSharpDbPipelineCatalogClient(f.Client).SavePipelineAsync(new()
        {
            Name = "hooks", Version = "1", Source = new() { Kind = PipelineSourceKind.CSharpDbTable, TableName = "output" },
            Destination = new() { Kind = PipelineDestinationKind.CSharpDbTable, TableName = "output" },
            Hooks = [new() { Event = PipelineCommandHookEvent.OnRunStarted, CommandName = "missing.command" }]
        }, ct: Ct);
        var validation = await f.Runtime.ValidateJobAsync(f.Job() with { Kind = JobKind.Pipeline, SourceName = "hooks" }, Ct);
        Assert.Contains(validation.Errors, e => e.Contains("not registered"));
        Assert.Empty((await f.Runtime.GetJobRunsAsync(ct: Ct)).Items);
    }

    public class FaultClient : DispatchProxy
    {
        public ICSharpDbClient Inner = null!;
        public bool FailCommit;
        public bool LoseAcknowledgement;
        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            if (targetMethod!.Name == nameof(ICSharpDbClient.CommitTransactionAsync) && FailCommit)
            { FailCommit = false; return Task.FromException(new IOException("Injected failure before commit")); }
            if (targetMethod.Name == nameof(ICSharpDbClient.CommitTransactionAsync) && LoseAcknowledgement)
            { LoseAcknowledgement = false; return CommitAndLoseResponse((string)args![0]!, (CancellationToken)args[1]!); }
            return targetMethod.Invoke(Inner, args);
        }
        private async Task CommitAndLoseResponse(string id, CancellationToken ct)
        { await Inner.CommitTransactionAsync(id, ct); throw new IOException("Injected lost commit acknowledgement"); }
    }

    [Fact]
    public async Task LostCommitAcknowledgement_ReloadsDurableManualRequest_BeforeRetry()
    {
        await using var f = await Fixture.Create(); await f.Runtime.DisposeAsync();
        var client = DispatchProxy.Create<ICSharpDbClient, FaultClient>(); var fault = (FaultClient)(object)client; fault.Inner = f.Client;
        await using var runtime = new JobsRuntime(client, f.Path, "test", timeProvider: f.Clock, activationDirectory: f.Activation);
        var job = await runtime.SaveJobAsync(f.Job(), Ct); await runtime.SetJobsActivationAsync(true, Ct);
        fault.LoseAcknowledgement = true;
        await Assert.ThrowsAsync<IOException>(() => runtime.RunJobNowAsync(job.Id, "retry", Ct));
        var run = await runtime.RunJobNowAsync(job.Id, "retry", Ct);
        Assert.Equal(run.Id, Assert.Single((await runtime.GetJobRunsAsync(ct: Ct)).Items).Id);
    }

    [Fact]
    public async Task HistoryLimit_PrunesCompletedRuns_AndPreservesOldActiveWork()
    {
        await using var f = await Fixture.Create();
        var job = await f.Runtime.SaveJobAsync(f.Job(), Ct);
        await f.Runtime.SetJobsActivationAsync(true, Ct);
        await f.Runtime.DisposeAsync();
        string Row(JobRun run) => $"('{run.Id}', '{job.Id}', '{JsonSerializer.Serialize(run, new JsonSerializerOptions(JsonSerializerDefaults.Web)).Replace("'", "''")}')";
        var records = Enumerable.Range(0, 1002).Select(i => new JobRun { Id = $"old-{i}", JobId = job.Id, JobName = job.Name,
            ScheduledUtc = f.Clock.Utc.AddHours(-2).AddSeconds(i), CompletedUtc = f.Clock.Utc.AddHours(-1).AddSeconds(i), Status = JobRunStatus.Succeeded }).ToList();
        records.Add(new() { Id = "old-queued", JobId = job.Id, JobName = job.Name, ScheduledUtc = f.Clock.Utc.AddDays(-100), Status = JobRunStatus.Queued });
        Assert.Null((await f.Client.ExecuteSqlAsync("INSERT INTO __jobs_runs VALUES " + string.Join(',', records.Select(Row)), Ct)).Error);
        var blocker = new BlockingExecutor(); f.Restart(blocker);
        await f.Runtime.TickAsync(Ct);
        await blocker.Started.Task.WaitAsync(TimeSpan.FromSeconds(5), Ct);
        Assert.Equal(1001, (await f.Runtime.GetJobRunsAsync(ct: Ct)).Total);
        Assert.Equal("old-queued", (await f.Runtime.GetJobsStatusAsync(Ct)).ActiveRunId);
        blocker.Release.SetResult(); await f.Idle(); await f.Runtime.TickAsync(Ct);
        Assert.Equal(1000, (await f.Runtime.GetJobRunsAsync(ct: Ct)).Total);
    }

    [Fact]
    public async Task HybridHost_PreservesExecutedRowsAndHistoryAfterReopen()
    {
        await using var f = await Fixture.Create(hybrid: true);
        var job = await f.Runtime.SaveJobAsync(f.Job(), Ct);
        await f.Runtime.SetJobsActivationAsync(true, Ct);
        var run = await f.Runtime.RunJobNowAsync(job.Id, "persist", Ct);
        await f.Runtime.TickAsync(Ct);
        Assert.Equal(JobRunStatus.Succeeded, (await f.Finished(run.Id)).Status);
        await f.Runtime.DisposeAsync();
        await f.Client.DisposeAsync();
        await using var reopened = CSharpDbClient.Create(new() { DataSource = f.Path, Transport = CSharpDbTransport.Direct });
        Assert.Single((await reopened.ExecuteSqlAsync("SELECT * FROM output", Ct)).Rows!);
        Assert.Single((await reopened.ExecuteSqlAsync("SELECT * FROM __jobs_runs", Ct)).Rows!);
        var count = await reopened.ExecuteSqlAsync("SELECT COUNT(*) FROM output", Ct);
        Assert.Equal(1L, Convert.ToInt64(Assert.Single(count.Rows!)[0]));
    }

    private sealed class BlockingExecutor : IJobExecutor
    {
        public readonly TaskCompletionSource Started = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource Release = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public int Executions;
        public Task<JobRun> ResolveAsync(JobDefinition job, JobRun run, CancellationToken ct) => Task.FromResult(run with { Definition = job, SourceSnapshot = "frozen" });
        public async Task<JobRun> ExecuteAsync(JobRun run, CancellationToken ct)
        { Executions++; Started.TrySetResult(); await Release.Task; return run with { Status = JobRunStatus.Succeeded }; }
    }

    private sealed class Clock : TimeProvider
    {
        private readonly List<ManualTimer> _timers = [];
        public DateTimeOffset Utc = DateTimeOffset.Parse("2026-12-06T12:00:00Z");
        public override DateTimeOffset GetUtcNow() => Utc;
        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        { var timer = new ManualTimer(callback, state); lock (_timers) _timers.Add(timer); return timer; }
        public void FireTimers() { lock (_timers) foreach (var timer in _timers.ToArray()) timer.Fire(); }
        private sealed class ManualTimer(TimerCallback callback, object? state) : ITimer
        {
            private bool _disposed;
            public void Fire() { if (!_disposed) callback(state); }
            public bool Change(TimeSpan dueTime, TimeSpan period) => !_disposed;
            public void Dispose() => _disposed = true;
            public ValueTask DisposeAsync() { Dispose(); return ValueTask.CompletedTask; }
        }
    }
    private sealed class Fixture : IAsyncDisposable
    {
        public string Directory { get; } = System.IO.Path.Combine(System.IO.Path.GetTempPath(), "csharpdb-jobs-tests", Guid.NewGuid().ToString("N"));
        public string Path => System.IO.Path.Combine(Directory, "jobs.db");
        public string Activation => System.IO.Path.Combine(Directory, "activation");
        public ICSharpDbClient Client { get; private set; } = null!;
        public JobsRuntime Runtime { get; private set; } = null!;
        public Clock Clock { get; } = new();
        public static async Task<Fixture> Create(IJobExecutor? executor = null, bool hybrid = false)
        {
            var f = new Fixture(); System.IO.Directory.CreateDirectory(f.Directory);
            f.Client = CSharpDbClient.Create(new() { DataSource = f.Path, Transport = CSharpDbTransport.Direct,
                HybridDatabaseOptions = hybrid ? new() : null,
                DirectDatabaseOptions = hybrid ? new DatabaseOptions { ImplicitInsertExecutionMode = ImplicitInsertExecutionMode.ConcurrentWriteTransactions }.ConfigureStorageEngine(b => b.UseWriteOptimizedPreset()) : null });
            var result = await f.Client.ExecuteSqlAsync("CREATE TABLE output (n INTEGER);", Ct);
            Assert.Null(result.Error);
            await f.Client.UpsertSavedQueryAsync("task", "INSERT INTO output VALUES (1);", Ct);
            f.Runtime = new(f.Client, f.Path, "test", executor, f.Clock, f.Activation);
            return f;
        }
        public void Restart(IJobExecutor? executor = null) => Runtime = new(Client, Path, "test", executor, Clock, Activation);
        public JobDefinition Job() => new() { Name = "test job", SourceName = "task", Schedule = new() { Kind = JobScheduleKind.Interval, TimeZoneId = "UTC", AnchorUtc = Clock.Utc, IntervalMinutes = 1 } };
        public async Task Idle()
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            while ((await Runtime.GetJobsStatusAsync(timeout.Token)).ActiveRunId is not null) await Task.Delay(10, timeout.Token);
        }
        public async Task<JobRun> Finished(string id) { await Idle(); return (await Runtime.GetJobRunsAsync(ct: Ct)).Items.Single(r => r.Id == id); }
        public async ValueTask DisposeAsync() { await Runtime.DisposeAsync(); await Client.DisposeAsync(); System.IO.Directory.Delete(Directory, true); }
    }
}
