using CSharpDB.Client.Jobs;
using CSharpDB.Client.Grpc;
using Grpc.Core;
namespace CSharpDB.Client.Internal;
internal sealed partial class GrpcTransportClient : ICSharpDbJobsClient
{
    public async Task<JobsStatus> GetJobsStatusAsync(CancellationToken ct = default)
    {
        try
        {
            using var call = _client.GetJobsStatusAsync(new(), cancellationToken: ct);
            return JobsWire.ToModel(await call.ResponseAsync.ConfigureAwait(false));
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.Unimplemented) { return new() { Message = "The server does not support Jobs & Scheduling." }; }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.Cancelled && ct.IsCancellationRequested) { throw new OperationCanceledException(ct); }
        catch (RpcException ex) { throw TranslateRpcException(ex); }
    }
    public async Task SetJobsActivationAsync(bool activated, CancellationToken ct = default)
    {
        using var call = _client.SetJobsActivationAsync(new() { Activated = activated }, cancellationToken: ct);
        var r = await CallAsync(call, static response => response, ct);
    }
    public async Task<IReadOnlyList<JobDefinition>> ListJobsAsync(bool includeArchived = false, CancellationToken ct = default)
    {
        using var call = _client.ListJobsAsync(new() { IncludeArchived = includeArchived }, cancellationToken: ct);
        var r = await CallAsync(call, static response => response, ct);
        return r.Items.Select(JobsWire.ToModel).ToArray();
    }
    public async Task<JobDefinition> SaveJobAsync(JobDefinition job, CancellationToken ct = default)
    {
        using var call = _client.SaveJobAsync(JobsWire.ToMessage(job), cancellationToken: ct);
        var r = await CallAsync(call, static response => response, ct);
        return JobsWire.ToModel(r);
    }
    public async Task SetJobEnabledAsync(string id, bool enabled, CancellationToken ct = default)
    {
        using var call = _client.SetJobEnabledAsync(new() { Id = id, Enabled = enabled }, cancellationToken: ct);
        var r = await CallAsync(call, static response => response, ct);
    }
    public async Task ArchiveJobAsync(string id, CancellationToken ct = default)
    {
        using var call = _client.ArchiveJobAsync(new() { Id = id }, cancellationToken: ct);
        var r = await CallAsync(call, static response => response, ct);
    }
    public async Task<JobValidation> ValidateJobAsync(JobDefinition job, CancellationToken ct = default)
    {
        using var call = _client.ValidateJobAsync(JobsWire.ToMessage(job), cancellationToken: ct);
        var r = await CallAsync(call, static response => response, ct);
        return JobsWire.ToModel(r);
    }
    public async Task<JobRun> RunJobNowAsync(string id, string requestKey, CancellationToken ct = default)
    {
        using var call = _client.RunJobNowAsync(new() { Id = id, RequestKey = requestKey }, cancellationToken: ct);
        var r = await CallAsync(call, static response => response, ct);
        return JobsWire.ToModel(r);
    }
    public async Task CancelJobRunAsync(string runId, CancellationToken ct = default)
    {
        using var call = _client.CancelJobRunAsync(new() { Id = runId }, cancellationToken: ct);
        var r = await CallAsync(call, static response => response, ct);
    }
    public async Task<JobRunPage> GetJobRunsAsync(string? jobId = null, int offset = 0, int limit = 50, CancellationToken ct = default)
    {
        using var call = _client.GetJobRunsAsync(new() { JobId = jobId ?? "", Offset = offset, Limit = limit }, cancellationToken: ct);
        var r = await CallAsync(call, static response => response, ct);
        return JobsWire.ToModel(r);
    }
}
