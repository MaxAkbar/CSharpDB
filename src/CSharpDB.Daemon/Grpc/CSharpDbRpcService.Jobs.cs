using CSharpDB.Client;
using CSharpDB.Client.Grpc;
using CSharpDB.Client.Jobs;
using Google.Protobuf.WellKnownTypes;
using Grpc.Core;
namespace CSharpDB.Daemon.Grpc;

public sealed partial class CSharpDbRpcService
{
    private ICSharpDbJobsClient Jobs => services?.GetService<ICSharpDbJobsClient>()
        ?? throw new RpcException(new Status(StatusCode.Unimplemented, "Jobs & Scheduling is unavailable."));
    public override Task<JobsStatusMessage> GetJobsStatus(Empty request, ServerCallContext context)
        => ExecuteAsync(context, ct => Jobs.GetJobsStatusAsync(ct), JobsWire.ToMessage);
    public override Task<Empty> SetJobsActivation(JobsActivationMessage request, ServerCallContext context)
        => ExecuteEmptyAsync(context, ct => Jobs.SetJobsActivationAsync(request.Activated, ct));
    public override Task<JobsListResponse> ListJobs(JobsListRequest request, ServerCallContext context)
        => ExecuteAsync(context, ct => Jobs.ListJobsAsync(request.IncludeArchived, ct),
            jobs => new JobsListResponse { Items = { jobs.Select(JobsWire.ToMessage) } });
    public override Task<JobDefinitionMessage> SaveJob(JobDefinitionMessage request, ServerCallContext context)
        => ExecuteAsync(context, ct => Jobs.SaveJobAsync(JobsWire.ToModel(request), ct), JobsWire.ToMessage);
    public override Task<Empty> SetJobEnabled(JobsEnabledMessage request, ServerCallContext context)
        => ExecuteEmptyAsync(context, ct => Jobs.SetJobEnabledAsync(request.Id, request.Enabled, ct));
    public override Task<Empty> ArchiveJob(JobsIdMessage request, ServerCallContext context)
        => ExecuteEmptyAsync(context, ct => Jobs.ArchiveJobAsync(request.Id, ct));
    public override Task<JobValidationMessage> ValidateJob(JobDefinitionMessage request, ServerCallContext context)
        => ExecuteAsync(context, ct => Jobs.ValidateJobAsync(JobsWire.ToModel(request), ct), JobsWire.ToMessage);
    public override Task<JobRunMessage> RunJobNow(JobsRunNowMessage request, ServerCallContext context)
        => ExecuteAsync(context, ct => Jobs.RunJobNowAsync(request.Id, request.RequestKey, ct), JobsWire.ToMessage);
    public override Task<Empty> CancelJobRun(JobsIdMessage request, ServerCallContext context)
        => ExecuteEmptyAsync(context, ct => Jobs.CancelJobRunAsync(request.Id, ct));
    public override Task<JobRunPageMessage> GetJobRuns(JobsRunsRequest request, ServerCallContext context)
        => ExecuteAsync(context, ct => Jobs.GetJobRunsAsync(string.IsNullOrEmpty(request.JobId) ? null : request.JobId, request.Offset, request.Limit, ct), JobsWire.ToMessage);
}
