using CSharpDB.Client;
using CSharpDB.Client.Jobs;
namespace CSharpDB.Api.Endpoints;

public static class JobsEndpoints
{
    public static RouteGroupBuilder MapJobsEndpoints(this RouteGroupBuilder group)
    {
        var jobs = group.MapGroup("/jobs");
        jobs.AddEndpointFilter(async (context, next) =>
        {
            try { return await next(context); }
            catch (NotSupportedException ex) { return Results.Json(new { error = ex.Message }, statusCode: 501); }
            catch (KeyNotFoundException ex) { return Results.NotFound(new { error = ex.Message }); }
            catch (ArgumentException ex) { return Results.BadRequest(new { error = ex.Message }); }
            catch (InvalidOperationException ex) { return Results.Conflict(new { error = ex.Message }); }
        });
        jobs.MapGet("/status", async (HttpContext c, CancellationToken ct) =>
            c.RequestServices.GetService<ICSharpDbJobsClient>() is { } service
                ? await service.GetJobsStatusAsync(ct)
                : new JobsStatus { Message = "This host does not support Jobs & Scheduling." });
        jobs.MapPost("/activation", async (HttpContext c, JobActivationRequest request, CancellationToken ct) =>
        { await Service(c).SetJobsActivationAsync(request.Activated, ct); return Results.NoContent(); });
        jobs.MapGet("/", (HttpContext c, bool? includeArchived, CancellationToken ct) => Service(c).ListJobsAsync(includeArchived ?? false, ct));
        jobs.MapPut("/", (HttpContext c, JobDefinition job, CancellationToken ct) => Service(c).SaveJobAsync(job, ct));
        jobs.MapPost("/{id}/enabled", async (HttpContext c, string id, JobEnabledRequest request, CancellationToken ct) =>
        { await Service(c).SetJobEnabledAsync(id, request.Enabled, ct); return Results.NoContent(); });
        jobs.MapPost("/{id}/archive", async (HttpContext c, string id, CancellationToken ct) =>
        { await Service(c).ArchiveJobAsync(id, ct); return Results.NoContent(); });
        jobs.MapPost("/validate", (HttpContext c, JobDefinition job, CancellationToken ct) => Service(c).ValidateJobAsync(job, ct));
        jobs.MapPost("/{id}/run", (HttpContext c, string id, JobRunNowRequest request, CancellationToken ct) => Service(c).RunJobNowAsync(id, request.RequestKey, ct));
        jobs.MapPost("/runs/{runId}/cancel", async (HttpContext c, string runId, CancellationToken ct) =>
        { await Service(c).CancelJobRunAsync(runId, ct); return Results.NoContent(); });
        jobs.MapGet("/runs", (HttpContext c, string? jobId, int? offset, int? limit, CancellationToken ct) =>
            Service(c).GetJobRunsAsync(string.IsNullOrEmpty(jobId) ? null : jobId, offset ?? 0, limit ?? 50, ct));
        return group;
    }
    private static ICSharpDbJobsClient Service(HttpContext c) => c.RequestServices.GetService<ICSharpDbJobsClient>()
        ?? throw new NotSupportedException("This host does not support Jobs & Scheduling.");
}
