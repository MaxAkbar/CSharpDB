using CSharpDB.Client.Jobs;

namespace CSharpDB.Client;

/// <summary>Optional scheduler capability. Direct SDK clients do not start a scheduler.</summary>
public interface ICSharpDbJobsClient
{
    Task<JobsStatus> GetJobsStatusAsync(CancellationToken ct = default);
    Task SetJobsActivationAsync(bool activated, CancellationToken ct = default);
    Task<IReadOnlyList<JobDefinition>> ListJobsAsync(bool includeArchived = false, CancellationToken ct = default);
    Task<JobDefinition> SaveJobAsync(JobDefinition job, CancellationToken ct = default);
    Task SetJobEnabledAsync(string id, bool enabled, CancellationToken ct = default);
    Task ArchiveJobAsync(string id, CancellationToken ct = default);
    Task<JobValidation> ValidateJobAsync(JobDefinition job, CancellationToken ct = default);
    Task<JobRun> RunJobNowAsync(string id, string requestKey, CancellationToken ct = default);
    Task CancelJobRunAsync(string runId, CancellationToken ct = default);
    Task<JobRunPage> GetJobRunsAsync(string? jobId = null, int offset = 0, int limit = 50, CancellationToken ct = default);
}
