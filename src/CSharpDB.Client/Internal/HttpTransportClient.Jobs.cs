using System.Net;
using CSharpDB.Client.Jobs;
namespace CSharpDB.Client.Internal;
internal sealed partial class HttpTransportClient : ICSharpDbJobsClient
{
    public async Task<JobsStatus> GetJobsStatusAsync(CancellationToken ct = default)
    {
        using var response = await SendAsync(HttpMethod.Get, BuildUri($"api/jobs/status"), null, ct);
        if (response.StatusCode is HttpStatusCode.NotFound or HttpStatusCode.NotImplemented) return new() { Message = "The server does not support Jobs & Scheduling." };
        return await ReadRequiredAsync<JobsStatus>(response, ct);
    }
    public async Task SetJobsActivationAsync(bool activated, CancellationToken ct = default)
    {
        using var response = await SendAsync(HttpMethod.Post, BuildUri($"api/jobs/activation"), new JobActivationRequest(activated), ct);
        await EnsureSuccessAsync(response, ct);
    }
    public async Task<IReadOnlyList<JobDefinition>> ListJobsAsync(bool includeArchived = false, CancellationToken ct = default)
    {
        using var response = await SendAsync(HttpMethod.Get, BuildUri($"api/jobs?includeArchived={includeArchived}"), null, ct);
        return await ReadRequiredAsync<List<JobDefinition>>(response, ct);
    }
    public async Task<JobDefinition> SaveJobAsync(JobDefinition job, CancellationToken ct = default)
    {
        using var response = await SendAsync(HttpMethod.Put, BuildUri($"api/jobs"), job, ct);
        return await ReadRequiredAsync<JobDefinition>(response, ct);
    }
    public async Task SetJobEnabledAsync(string id, bool enabled, CancellationToken ct = default)
    {
        using var response = await SendAsync(HttpMethod.Post, BuildUri($"api/jobs/{Escape(id)}/enabled"), new JobEnabledRequest(enabled), ct);
        await EnsureSuccessAsync(response, ct);
    }
    public async Task ArchiveJobAsync(string id, CancellationToken ct = default)
    {
        using var response = await SendAsync(HttpMethod.Post, BuildUri($"api/jobs/{Escape(id)}/archive"), null, ct);
        await EnsureSuccessAsync(response, ct);
    }
    public async Task<JobValidation> ValidateJobAsync(JobDefinition job, CancellationToken ct = default)
    {
        using var response = await SendAsync(HttpMethod.Post, BuildUri($"api/jobs/validate"), job, ct);
        return await ReadRequiredAsync<JobValidation>(response, ct);
    }
    public async Task<JobRun> RunJobNowAsync(string id, string requestKey, CancellationToken ct = default)
    {
        using var response = await SendAsync(HttpMethod.Post, BuildUri($"api/jobs/{Escape(id)}/run"), new JobRunNowRequest(requestKey), ct);
        return await ReadRequiredAsync<JobRun>(response, ct);
    }
    public async Task CancelJobRunAsync(string runId, CancellationToken ct = default)
    {
        using var response = await SendAsync(HttpMethod.Post, BuildUri($"api/jobs/runs/{Escape(runId)}/cancel"), null, ct);
        await EnsureSuccessAsync(response, ct);
    }
    public async Task<JobRunPage> GetJobRunsAsync(string? jobId = null, int offset = 0, int limit = 50, CancellationToken ct = default)
    {
        using var response = await SendAsync(HttpMethod.Get, BuildUri($"api/jobs/runs?jobId={Escape(jobId ?? "")}&offset={offset}&limit={limit}"), null, ct);
        return await ReadRequiredAsync<JobRunPage>(response, ct);
    }
}
