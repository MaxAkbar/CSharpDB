using CSharpDB.Client.Jobs;
namespace CSharpDB.Client;
public sealed partial class CSharpDbClient : ICSharpDbJobsClient
{
    private ICSharpDbJobsClient JobsClient => _inner as ICSharpDbJobsClient ?? throw new NotSupportedException("Jobs require a scheduler host. Direct SDK clients do not start one.");
    public Task<JobsStatus> GetJobsStatusAsync(CancellationToken ct = default) => _inner is ICSharpDbJobsClient jobs ? jobs.GetJobsStatusAsync(ct) : Task.FromResult(new JobsStatus { Message = "Scheduling requires Studio or a daemon host." });
    public Task SetJobsActivationAsync(bool activated, CancellationToken ct = default) => JobsClient.SetJobsActivationAsync(activated, ct);
    public Task<IReadOnlyList<JobDefinition>> ListJobsAsync(bool includeArchived = false, CancellationToken ct = default) => JobsClient.ListJobsAsync(includeArchived, ct);
    public Task<JobDefinition> SaveJobAsync(JobDefinition job, CancellationToken ct = default) => JobsClient.SaveJobAsync(job, ct);
    public Task SetJobEnabledAsync(string id, bool enabled, CancellationToken ct = default) => JobsClient.SetJobEnabledAsync(id, enabled, ct);
    public Task ArchiveJobAsync(string id, CancellationToken ct = default) => JobsClient.ArchiveJobAsync(id, ct);
    public Task<JobValidation> ValidateJobAsync(JobDefinition job, CancellationToken ct = default) => JobsClient.ValidateJobAsync(job, ct);
    public Task<JobRun> RunJobNowAsync(string id, string requestKey, CancellationToken ct = default) => JobsClient.RunJobNowAsync(id, requestKey, ct);
    public Task CancelJobRunAsync(string runId, CancellationToken ct = default) => JobsClient.CancelJobRunAsync(runId, ct);
    public Task<JobRunPage> GetJobRunsAsync(string? jobId = null, int offset = 0, int limit = 50, CancellationToken ct = default) => JobsClient.GetJobRunsAsync(jobId, offset, limit, ct);
}
