using CSharpDB.Client;
using CSharpDB.Client.Jobs;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
namespace CSharpDB.Jobs;

public sealed record JobsConnection(ICSharpDbClient Client, string? LocalPath, Func<ValueTask>? Release = null, Func<bool>? IsReady = null);

/// <summary>Owns runtime lifetime without opening a second database client.</summary>
public sealed class JobsHostService(Func<JobsConnection> acquire, string host, ILogger<JobsHostService> logger,
    Func<ICSharpDbClient, IJobExecutor>? executorFactory = null) : BackgroundService, ICSharpDbJobsClient
{
    private readonly SemaphoreSlim _lifecycle = new(1, 1);
    private JobsConnection? _connection;
    private JobsRuntime? _runtime;
    private ICSharpDbJobsClient? _remote;
    private bool _suspended, _stopped;

    private void Connect()
    {
        if (_suspended || _stopped) throw new InvalidOperationException("The scheduler is stopping or switching databases.");
        if (_connection is not null) return;
        _connection = acquire();
        if (_connection.Client is CSharpDbShardedClient)
            return;
        if (_connection.LocalPath is { } path)
            _runtime = new(_connection.Client, path, host, executorFactory?.Invoke(_connection.Client), logger: logger);
        else _remote = _connection.Client as ICSharpDbJobsClient;
    }

    private async Task<T> WithJobs<T>(Func<ICSharpDbJobsClient, Task<T>> action, CancellationToken ct)
    {
        await _lifecycle.WaitAsync(ct);
        try
        {
            Connect();
            return await action((ICSharpDbJobsClient?)_runtime ?? _remote
                ?? throw new NotSupportedException("Jobs require a single, non-sharded database and a compatible execution host."));
        }
        finally { _lifecycle.Release(); }
    }

    public async Task<JobsStatus> GetJobsStatusAsync(CancellationToken ct = default)
    {
        try { return await WithJobs(async j =>
        {
            var status = await j.GetJobsStatusAsync(ct);
            return _runtime is not null && !(_connection!.IsReady?.Invoke() ?? true)
                ? status with { Ready = false, Message = "The database host is not ready. New dispatch is suspended." } : status;
        }, ct); }
        catch (Exception ex) when (ex is NotSupportedException or InvalidOperationException)
        { return new() { Message = ex.Message, Host = host }; }
    }
    public Task SetJobsActivationAsync(bool activated, CancellationToken ct = default) => WithJobs(async j => { await j.SetJobsActivationAsync(activated, ct); return true; }, ct);
    public Task<IReadOnlyList<JobDefinition>> ListJobsAsync(bool includeArchived = false, CancellationToken ct = default) => WithJobs(j => j.ListJobsAsync(includeArchived, ct), ct);
    public Task<JobDefinition> SaveJobAsync(JobDefinition job, CancellationToken ct = default) => WithJobs(j => j.SaveJobAsync(job, ct), ct);
    public Task SetJobEnabledAsync(string id, bool enabled, CancellationToken ct = default) => WithJobs(async j => { await j.SetJobEnabledAsync(id, enabled, ct); return true; }, ct);
    public Task ArchiveJobAsync(string id, CancellationToken ct = default) => WithJobs(async j => { await j.ArchiveJobAsync(id, ct); return true; }, ct);
    public Task<JobValidation> ValidateJobAsync(JobDefinition job, CancellationToken ct = default) => WithJobs(j => j.ValidateJobAsync(job, ct), ct);
    public Task<JobRun> RunJobNowAsync(string id, string requestKey, CancellationToken ct = default) => WithJobs(j => j.RunJobNowAsync(id, requestKey, ct), ct);
    public Task CancelJobRunAsync(string runId, CancellationToken ct = default) => WithJobs(async j => { await j.CancelJobRunAsync(runId, ct); return true; }, ct);
    public Task<JobRunPage> GetJobRunsAsync(string? jobId = null, int offset = 0, int limit = 50, CancellationToken ct = default) => WithJobs(j => j.GetJobRunsAsync(jobId, offset, limit, ct), ct);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                await _lifecycle.WaitAsync(stoppingToken);
                try
                {
                    if (!_suspended && !_stopped)
                    {
                        Connect();
                        if (_runtime is not null && (_connection!.IsReady?.Invoke() ?? true))
                            await _runtime.TickAsync(stoppingToken);
                    }
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                { logger.LogError(ex, "Scheduler host failed to initialize"); }
                finally { _lifecycle.Release(); }
                await Task.Delay(TimeSpan.FromSeconds(15), stoppingToken);
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { }
    }

    public async Task SuspendAsync()
    {
        await _lifecycle.WaitAsync();
        try
        {
            _suspended = true;
            if (_runtime is not null) await _runtime.DisposeAsync();
            _runtime = null; _remote = null;
            if (_connection?.Release is { } release) await release();
            _connection = null;
        }
        finally { _lifecycle.Release(); }
    }

    public void Resume() => _suspended = false;

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        _stopped = true;
        // Retain database ownership until cancellation has actually drained.
        await SuspendAsync();
        await base.StopAsync(cancellationToken);
    }
}
