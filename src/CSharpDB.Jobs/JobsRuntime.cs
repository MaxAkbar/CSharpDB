using System.Security.Cryptography;
using System.Text;
using CSharpDB.Client;
using CSharpDB.Client.Jobs;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace CSharpDB.Jobs;

/// <summary>One database owner, one execution slot. The host calls TickAsync every 15 seconds.</summary>
public sealed class JobsRuntime : ICSharpDbJobsClient, IAsyncDisposable
{
    private readonly ICSharpDbClient _client;
    private readonly JobCatalog _catalog;
    private readonly IJobExecutor _executor;
    private readonly TimeProvider _time;
    private readonly string _host;
    private readonly string _path;
    private readonly string _activationPath;
    private readonly ILogger _logger;
    private readonly SemaphoreSlim _gate = new(1, 1);
    private readonly Dictionary<string, JobDefinition> _jobs = [];
    private readonly Dictionary<string, JobRun> _runs = [];
    private FileStream? _owner;
    private string? _identity;
    private bool _activated, _ready, _stopping, _faulted;
    private Task? _execution;
    private CancellationTokenSource? _activeCancellation;
    private string? _activeId, _lastError;
    private DateTimeOffset? _lastDispatch;

    public JobsRuntime(ICSharpDbClient client, string databasePath, string host,
        IJobExecutor? executor = null, TimeProvider? timeProvider = null, string? activationDirectory = null, ILogger? logger = null)
    {
        _client = client;
        _catalog = new(client);
        _executor = executor ?? new JobExecutor(client);
        _time = timeProvider ?? TimeProvider.System;
        _host = host;
        string fullPath = Path.GetFullPath(databasePath);
        _path = File.Exists(fullPath) ? new FileInfo(fullPath).ResolveLinkTarget(returnFinalTarget: true)?.FullName ?? fullPath : fullPath;
        // Host activation is deliberately outside the portable database and backup.
        string key = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(host + "|" +
            (OperatingSystem.IsWindows() ? _path.ToUpperInvariant() : _path))));
        _activationPath = Path.Combine(activationDirectory ?? Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData), "CSharpDB", "Jobs"), key + ".activation");
        _logger = logger ?? NullLogger.Instance;
    }

    private DateTimeOffset Now => _time.GetUtcNow();
    private static bool Active(JobRun run) => run.Status is JobRunStatus.Queued or JobRunStatus.Running;

    private async Task Initialize(CancellationToken ct)
    {
        if (_identity is not null) return;
        ObjectDisposedException.ThrowIf(_stopping, this);
        await _client.GetInfoAsync(ct);
        _owner ??= new FileStream(_path + ".jobs.lock", FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None);
        string identity = await _catalog.InitializeAsync(ct);
        var state = await _catalog.LoadAsync(ct);
        var interrupted = state.Runs.Where(r => r.Status == JobRunStatus.Running).Select(r => r with
        {
            Status = JobRunStatus.Interrupted, CompletedUtc = Now,
            Message = "Execution host stopped before recording completion. Effects may have occurred; this run will not be replayed."
        }).ToArray();
        await _catalog.SaveAsync([], interrupted, ct: ct);
        foreach (var job in state.Jobs) _jobs[job.Id] = job;
        foreach (var run in state.Runs) _runs[run.Id] = run;
        foreach (var run in interrupted) _runs[run.Id] = run;
        _identity = identity;
        _activated = File.Exists(_activationPath) && await File.ReadAllTextAsync(_activationPath, ct) == identity;
        _ready = true;
    }

    private async Task<T> Locked<T>(Func<Task<T>> action, CancellationToken ct)
    {
        await _gate.WaitAsync(ct);
        try { ObjectDisposedException.ThrowIf(_stopping, this); await Initialize(ct); return await action(); }
        finally { _gate.Release(); }
    }

    public async Task<JobsStatus> GetJobsStatusAsync(CancellationToken ct = default)
    {
        try { return await Locked(() => Task.FromResult(Status()), ct); }
        catch (Exception ex) when (ex is not OperationCanceledException)
        { return new() { Supported = true, Host = _host, Message = ex.Message, LastError = ex.Message }; }
    }

    private JobsStatus Status() => new()
    {
        Supported = true, Activated = _activated, Ready = _ready && !_stopping && !_faulted,
        Host = _host, QueueDepth = _runs.Values.Count(r => r.Status == JobRunStatus.Queued),
        ActiveRunId = _activeId, LastDispatchUtc = _lastDispatch, LastError = _lastError,
        Message = _activated ? "Scheduling is active on this host." : "Activate scheduling for this database on this host to run jobs."
    };

    public Task SetJobsActivationAsync(bool activated, CancellationToken ct = default) => Locked(async () =>
    {
        Directory.CreateDirectory(Path.GetDirectoryName(_activationPath)!);
        string temp = _activationPath + ".tmp-" + Guid.NewGuid().ToString("N");
        await File.WriteAllTextAsync(temp, activated ? _identity : "", ct);
        File.Move(temp, _activationPath, true);
        _activated = activated;
        return true;
    }, ct);

    public Task<IReadOnlyList<JobDefinition>> ListJobsAsync(bool includeArchived = false, CancellationToken ct = default) =>
        Locked(() => Task.FromResult<IReadOnlyList<JobDefinition>>(_jobs.Values.Where(j => includeArchived || !j.Archived).OrderBy(j => j.Name).ToArray()), ct);

    public Task<JobValidation> ValidateJobAsync(JobDefinition job, CancellationToken ct = default) => Locked(() => Validate(job, ct), ct);

    private async Task<JobValidation> Validate(JobDefinition job, CancellationToken ct)
    {
        var errors = new List<string>();
        IReadOnlyList<DateTimeOffset> next = [];
        if (job.Schedule is null) return new(["A schedule is required."], []);
        if (string.IsNullOrWhiteSpace(job.Name) || job.Name.Length > 200) errors.Add("A job name of 1–200 characters is required.");
        if (!Enum.IsDefined(job.Kind) || !Enum.IsDefined(job.MisfirePolicy)) errors.Add("Invalid job type or missed-run policy.");
        if (job.TimeoutMinutes is < 1 or > 10080) errors.Add("Timeout must be between 1 minute and 7 days.");
        try { next = JobScheduleEvaluator.Preview(job.Schedule, Now); }
        catch (Exception ex) when (ex is ArgumentException or TimeZoneNotFoundException or InvalidTimeZoneException or Cronos.CronFormatException)
        { errors.Add(ex.Message); }
        try { await _executor.ResolveAsync(job, NewRun(job, Now), ct); }
        catch (Exception ex) when (ex is not OperationCanceledException) { errors.Add(ex.Message); }
        return new(errors, next);
    }

    public Task<JobDefinition> SaveJobAsync(JobDefinition job, CancellationToken ct = default) => Locked(async () =>
    {
        var validation = await Validate(job, ct);
        if (!validation.IsValid) throw new ArgumentException(string.Join(" ", validation.Errors));
        bool exists = !string.IsNullOrEmpty(job.Id);
        JobDefinition? old = exists ? Find(job.Id) : null;
        if (old is not null && (old.Revision != job.Revision || old.Archived))
            throw new InvalidOperationException("The job changed or was archived. Refresh before editing.");
        var saved = job with
        {
            Id = old?.Id ?? Guid.NewGuid().ToString("N"), Enabled = old?.Enabled ?? false,
            Archived = false, Revision = (old?.Revision ?? 0) + 1, UpdatedUtc = Now,
            NextRunUtc = old?.Enabled == true ? JobScheduleEvaluator.Next(job.Schedule, Now, true) : null
        };
        await Persist([saved], [], ct);
        return saved;
    }, ct);

    public Task SetJobEnabledAsync(string id, bool enabled, CancellationToken ct = default) => Locked(async () =>
    {
        var job = Find(id);
        if (job.Archived) throw new InvalidOperationException("Archived jobs cannot be enabled.");
        if (enabled)
        {
            var validation = await Validate(job, ct);
            if (!validation.IsValid || validation.NextOccurrences.Count == 0)
                throw new ArgumentException(string.Join(" ", validation.Errors.Append(validation.NextOccurrences.Count == 0 ? "Schedule has no future occurrence." : "")));
        }
        job = job with { Enabled = enabled, Revision = job.Revision + 1, UpdatedUtc = Now, NextRunUtc = enabled ? JobScheduleEvaluator.Next(job.Schedule, Now, true) : null };
        await Persist([job], enabled ? [] : CancelQueued(id), ct);
        return true;
    }, ct);

    public Task ArchiveJobAsync(string id, CancellationToken ct = default) => Locked(async () =>
    {
        var job = Find(id) with { Archived = true, Enabled = false, NextRunUtc = null, UpdatedUtc = Now };
        await Persist([job with { Revision = job.Revision + 1 }], CancelQueued(id), ct);
        return true;
    }, ct);

    private JobRun[] CancelQueued(string id) => _runs.Values.Where(r => r.JobId == id && r.Status == JobRunStatus.Queued)
        .Select(r => r with { Status = JobRunStatus.Canceled, CompletedUtc = Now, Message = "Job disabled or archived before execution." }).ToArray();

    public Task<JobRun> RunJobNowAsync(string id, string requestKey, CancellationToken ct = default) => Locked(async () =>
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(requestKey);
        if (requestKey.Length > 128) throw new ArgumentException("Request key is too long.");
        var existing = _runs.Values.FirstOrDefault(r => r.JobId == id && r.RequestKey == requestKey);
        if (existing is not null) return existing;
        var job = Find(id);
        if (job.Archived) throw new InvalidOperationException("Archived jobs cannot run.");
        if (!_activated || !_ready || _faulted) throw new InvalidOperationException("Activate a ready scheduler before running jobs.");
        if (_runs.Values.Any(r => r.JobId == id && Active(r))) throw new InvalidOperationException("This job is already queued or running.");
        var run = NewRun(job, Now) with { Id = Guid.NewGuid().ToString("N"), Manual = true, RequestKey = requestKey };
        await Persist([], [run], ct);
        return run;
    }, ct);

    public Task CancelJobRunAsync(string runId, CancellationToken ct = default) => Locked(async () =>
    {
        var run = _runs.GetValueOrDefault(runId) ?? throw new KeyNotFoundException("Run not found.");
        if (run.Status == JobRunStatus.Queued)
            await Persist([], [run with { Status = JobRunStatus.Canceled, CompletedUtc = Now, Message = "Canceled before execution." }], ct);
        else if (runId == _activeId) _activeCancellation?.Cancel();
        return true;
    }, ct);

    public Task<JobRunPage> GetJobRunsAsync(string? jobId = null, int offset = 0, int limit = 50, CancellationToken ct = default) => Locked(() =>
    {
        ArgumentOutOfRangeException.ThrowIfNegative(offset);
        if (limit is < 1 or > 100) throw new ArgumentOutOfRangeException(nameof(limit));
        var runs = _runs.Values.Where(r => jobId is null || r.JobId == jobId).OrderByDescending(r => r.ScheduledUtc).ThenByDescending(r => r.Id).ToArray();
        return Task.FromResult(new JobRunPage(runs.Skip(offset).Take(limit).ToArray(), runs.Length, offset));
    }, ct);

    public async Task TickAsync(CancellationToken ct = default)
    {
        await _gate.WaitAsync(ct);
        try
        {
            if (_stopping || _faulted) return;
            await Initialize(ct);
            // A lost readiness check stops new dispatch, including Run Now's queue.
            await _client.GetInfoAsync(ct);
            _ready = true;
            if (!_activated) return;
            var now = Now;
            foreach (var job in _jobs.Values.Where(j => j.Enabled && !j.Archived && j.NextRunUtc <= now).ToArray())
            {
                var first = job.NextRunUtc!.Value;
                var last = JobScheduleEvaluator.LastDue(job.Schedule, first, now);
                bool busy = _runs.Values.Any(r => r.JobId == job.Id && Active(r));
                bool late = now - first > TimeSpan.FromSeconds(60);
                var records = new List<JobRun>();
                if (busy || (late && job.MisfirePolicy == JobMisfirePolicy.Skip))
                    records.Add(NewRun(job, first) with { Status = JobRunStatus.Skipped, CompletedUtc = now, MissedThroughUtc = last, Message = busy ? "Job already queued or running." : "Missed while scheduler was unavailable; Skip policy." });
                else
                {
                    if (last > first)
                        records.Add(NewRun(job, first) with { Id = OccurrenceId(job.Id, first) + "-missed", Status = JobRunStatus.Skipped, CompletedUtc = now, MissedThroughUtc = last.AddTicks(-1), Message = "Missed occurrences coalesced; only the latest occurrence is queued." });
                    records.Add(NewRun(job, last));
                }
                await Persist([job with { NextRunUtc = JobScheduleEvaluator.Next(job.Schedule, now) }], records.Where(r => !_runs.ContainsKey(r.Id)), ct);
            }
            await Prune(ct);
            if (_execution is not null) return;
            var queued = _runs.Values.Where(r => r.Status == JobRunStatus.Queued).OrderBy(r => r.ScheduledUtc).ThenBy(r => r.Id).FirstOrDefault();
            if (queued is null) return;
            var running = queued with { Status = JobRunStatus.Running, StartedUtc = now, Host = _host, Definition = Find(queued.JobId) };
            await Persist([], [running], ct);
            _activeId = running.Id;
            _lastDispatch = now;
            _activeCancellation = new();
            _execution = Task.Run(() => Execute(running, _activeCancellation.Token), CancellationToken.None);
            _logger.LogInformation("Dispatching job {JobId}, run {RunId} on {Host}", running.JobId, running.Id, _host);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _ready = false; _lastError = ex.Message;
            _logger.LogError(ex, "Jobs scheduler dispatch failed on {Host}", _host);
        }
        finally { _gate.Release(); }
    }

    private async Task Execute(JobRun run, CancellationToken cancel)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(run.Definition!.TimeoutMinutes), _time);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancel, timeout.Token);
        try
        {
            run = await _executor.ResolveAsync(run.Definition, run, linked.Token);
            await _gate.WaitAsync(CancellationToken.None);
            try { await Persist([], [run], CancellationToken.None); }
            finally { _gate.Release(); }
            // The resolved source and settings are durable before any user action starts.
            run = await _executor.ExecuteAsync(run, linked.Token);
        }
        catch (OperationCanceledException) when (linked.IsCancellationRequested)
        { run = run with { Status = timeout.IsCancellationRequested ? JobRunStatus.TimedOut : JobRunStatus.Canceled, Message = "Execution stopped after cancellation. Partial effects may remain." }; }
        catch (Exception ex)
        { run = run with { Status = JobRunStatus.Failed, Message = ex.Message }; }
        if (linked.IsCancellationRequested)
            run = run with { Status = timeout.IsCancellationRequested ? JobRunStatus.TimedOut : JobRunStatus.Canceled, Message = "Cancellation requested; action has now stopped. Partial effects may remain. " + run.Message };
        await _gate.WaitAsync(CancellationToken.None);
        try
        {
            await Persist([], [run with { CompletedUtc = Now }], CancellationToken.None);
            _logger.LogInformation("Job run {RunId} finished: {Status}", run.Id, run.Status);
        }
        catch (Exception ex)
        {
            _faulted = true; _lastError = "Could not record run completion; restart required. " + ex.Message;
            _logger.LogError(ex, "Failed to persist job completion {RunId}; dispatch stopped", run.Id);
        }
        finally
        {
            _activeCancellation?.Dispose(); _activeCancellation = null;
            _activeId = null; _execution = null;
            _gate.Release();
        }
    }

    private async Task Prune(CancellationToken ct)
    {
        var remove = _runs.Values.Where(r => !Active(r)).GroupBy(r => r.JobId)
            .SelectMany(g => g.OrderByDescending(r => r.CompletedUtc).Where((r, i) => i >= 1000 || r.CompletedUtc < Now.AddDays(-90)))
            .Select(r => r.Id).ToArray();
        if (remove.Length == 0) return;
        await _catalog.SaveAsync([], [], remove, ct);
        foreach (var id in remove) _runs.Remove(id);
    }

    private async Task Persist(IEnumerable<JobDefinition> jobs, IEnumerable<JobRun> runs, CancellationToken ct)
    {
        var jobList = jobs.ToArray(); var runList = runs.ToArray();
        try { await _catalog.SaveAsync(jobList, runList, ct: ct); }
        catch
        {
            // A canceled/lost commit acknowledgement does not prove rollback.
            // Reconcile durable state before accepting another request key or claim.
            try
            {
                var state = await _catalog.LoadAsync(CancellationToken.None);
                _jobs.Clear(); _runs.Clear();
                foreach (var job in state.Jobs) _jobs[job.Id] = job;
                foreach (var run in state.Runs) _runs[run.Id] = run;
            }
            catch (Exception ex)
            {
                _faulted = true; _lastError = "Catalog state is uncertain; restart required. " + ex.Message;
            }
            throw;
        }
        foreach (var job in jobList) _jobs[job.Id] = job;
        foreach (var run in runList) _runs[run.Id] = run;
    }
    private JobDefinition Find(string id) => _jobs.GetValueOrDefault(id) ?? throw new KeyNotFoundException("Job not found.");
    private static string OccurrenceId(string id, DateTimeOffset due) => id + "-" + due.UtcTicks;
    private JobRun NewRun(JobDefinition job, DateTimeOffset due) => new()
    {
        Id = OccurrenceId(job.Id, due), JobId = job.Id, JobName = job.Name,
        ScheduledUtc = due, Status = JobRunStatus.Queued, Host = _host
    };

    public async ValueTask DisposeAsync()
    {
        Task? execution;
        await _gate.WaitAsync();
        try { _stopping = true; _activeCancellation?.Cancel(); execution = _execution; }
        finally { _gate.Release(); }
        if (execution is not null) await execution;
        // Never release ownership while an action may still be executing.
        _owner?.Dispose(); _owner = null;
    }
}
