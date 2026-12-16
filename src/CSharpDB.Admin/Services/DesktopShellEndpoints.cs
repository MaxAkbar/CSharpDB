using System.Net;
using System.Security.Cryptography;
using System.Text;
using CSharpDB.Observability;
using Microsoft.AspNetCore.Http.HttpResults;
using Microsoft.AspNetCore.Routing;

namespace CSharpDB.Admin.Services;

public static class DesktopShellEndpoints
{
    public const string TokenHeaderName = "X-CSharpDB-Desktop-Shell-Token";

    private const string DesktopShellEnabledKey = "CSharpDB:DesktopShell";
    private const string DesktopShellTokenKey = "CSharpDB:DesktopShellToken";

    public static IEndpointRouteBuilder MapCSharpDbDesktopShellEndpoints(this IEndpointRouteBuilder endpoints)
    {
        endpoints.MapGet("/healthz", () => Results.Ok(new { status = "ok" }));

        IConfiguration configuration = endpoints.ServiceProvider.GetRequiredService<IConfiguration>();
        CSharpDbHealthOptions health = endpoints.ServiceProvider
            .GetRequiredService<CSharpDbHealthOptions>();
        if (health.Enabled)
        {
            ThrowIfEndpointAlreadyUsesPath(endpoints, health.LivenessPath);
            ThrowIfEndpointAlreadyUsesPath(endpoints, health.ReadinessPath);
            endpoints.MapGet(
                health.LivenessPath,
                () => Results.Json(new { status = "healthy" }));
            endpoints.MapGet(
                health.ReadinessPath,
                (AdminHostReadinessService readiness) =>
                {
                    bool healthy = readiness.Snapshot.IsReady;
                    return Results.Json(
                        new { status = healthy ? "healthy" : "unhealthy" },
                        statusCode: healthy
                            ? StatusCodes.Status200OK
                            : StatusCodes.Status503ServiceUnavailable);
                });
        }

        if (!configuration.GetValue<bool>(DesktopShellEnabledKey))
            return endpoints;

        endpoints.MapPost("/_desktop/project-folder", (HttpContext context, OpenDatabaseRequest request, DesktopProjectFolders folders) =>
        {
            if (!IsLoopbackRequest(context)) return Results.NotFound();
            string? token = configuration[DesktopShellTokenKey];
            if (string.IsNullOrEmpty(token) || !RequestHasValidToken(context, token)) return Results.Unauthorized();
            if (string.IsNullOrWhiteSpace(request.DatabasePath)) return Results.BadRequest();
            return Results.Text(folders.Register(request.DatabasePath));
        }).DisableAntiforgery();

        endpoints.MapPost("/_desktop/shutdown", (HttpContext context, IHostApplicationLifetime lifetime) =>
        {
            if (!IsLoopbackRequest(context)) return Results.NotFound();
            string? token = configuration[DesktopShellTokenKey];
            if (string.IsNullOrWhiteSpace(token)) return Results.StatusCode(503);
            if (!RequestHasValidToken(context, token)) return Results.Unauthorized();
            context.Response.OnCompleted(() => { lifetime.StopApplication(); return Task.CompletedTask; });
            return Results.Accepted();
        }).DisableAntiforgery();

        endpoints.MapPost(
                "/_desktop/open-database",
                async Task<Results<Ok<OpenDatabaseResponse>, BadRequest<string>, UnauthorizedHttpResult, StatusCodeHttpResult, NotFound>> (
                    HttpContext context,
                    OpenDatabaseRequest request,
                    DatabaseClientHolder holder) =>
                {
                    if (!IsLoopbackRequest(context))
                        return TypedResults.NotFound();

                    string? configuredToken = configuration[DesktopShellTokenKey];
                    if (string.IsNullOrWhiteSpace(configuredToken))
                        return TypedResults.StatusCode(StatusCodes.Status503ServiceUnavailable);

                    if (!RequestHasValidToken(context, configuredToken))
                        return TypedResults.Unauthorized();

                    if (string.IsNullOrWhiteSpace(request.DatabasePath))
                        return TypedResults.BadRequest("A databasePath value is required.");

                    await holder.SwitchAsync(request.DatabasePath.Trim());

                    return TypedResults.Ok(new OpenDatabaseResponse(holder.DataSource));
                })
            .DisableAntiforgery();

        return endpoints;
    }

    private static void ThrowIfEndpointAlreadyUsesPath(
        IEndpointRouteBuilder endpoints,
        string path)
    {
        string normalized = path.TrimEnd('/');
        foreach (EndpointDataSource source in endpoints.DataSources)
        {
            foreach (RouteEndpoint endpoint in source.Endpoints
                         .OfType<RouteEndpoint>())
            {
                string? rawText = endpoint.RoutePattern.RawText;
                if (rawText is null)
                    continue;
                string existing = rawText.StartsWith('/')
                    ? rawText.TrimEnd('/')
                    : "/" + rawText.TrimEnd('/');
                if (string.Equals(
                        normalized,
                        existing,
                        StringComparison.OrdinalIgnoreCase))
                {
                    throw new InvalidOperationException(
                        "An Admin health path collides with an existing endpoint route.");
                }
            }
        }
    }

    private static bool IsLoopbackRequest(HttpContext context)
    {
        IPAddress? remoteIpAddress = context.Connection.RemoteIpAddress;
        return remoteIpAddress is null || IPAddress.IsLoopback(remoteIpAddress);
    }

    private static bool RequestHasValidToken(HttpContext context, string configuredToken)
    {
        if (!context.Request.Headers.TryGetValue(TokenHeaderName, out var providedValues))
            return false;

        string? provided = providedValues.FirstOrDefault();
        if (string.IsNullOrWhiteSpace(provided))
            return false;

        byte[] expectedBytes = Encoding.UTF8.GetBytes(configuredToken);
        byte[] providedBytes = Encoding.UTF8.GetBytes(provided);

        return expectedBytes.Length == providedBytes.Length &&
               CryptographicOperations.FixedTimeEquals(expectedBytes, providedBytes);
    }

    public sealed record OpenDatabaseRequest(string? DatabasePath);

    public sealed record OpenDatabaseResponse(string DataSource);
}
