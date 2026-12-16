using System.Net;
using CSharpDB.Client;
using CSharpDB.Client.Jobs;
using CSharpDB.Jobs;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace CSharpDB.Daemon.Tests;

public sealed class JobsTransportTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(CSharpDbTransport.Http)]
    [InlineData(CSharpDbTransport.Grpc)]
    public async Task Jobs_RoundTrip_ExecuteAndRetainHistory_ThroughBothTransports(CSharpDbTransport transport)
    {
        string folder = Path.Combine(Path.GetTempPath(), "jobs-transport-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(folder);
        try
        {
            await using var factory = new Factory(Path.Combine(folder, "jobs.db"));
            using var http = new HttpClient(factory.Server.CreateHandler()) { BaseAddress = new("http://localhost"), DefaultRequestVersion = HttpVersion.Version20, DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact };
            await using var client = CSharpDbClient.Create(new() { Transport = transport, Endpoint = "http://localhost", HttpClient = http, ApiKey = "jobs-test-key" });
            var jobs = Assert.IsAssignableFrom<ICSharpDbJobsClient>(client);
            var status = await jobs.GetJobsStatusAsync(Ct);
            Assert.True(status.Supported);
            Assert.False(status.Activated);
            await client.UpsertSavedQueryAsync("scheduled", "SELECT 42", Ct);
            var definition = new JobDefinition { Name = "transport job", SourceName = "scheduled", Schedule = new() { Kind = JobScheduleKind.Cron, TimeZoneId = "UTC", Cron = "0 9 * * MON-FRI" } };
            var validation = await jobs.ValidateJobAsync(definition, Ct);
            Assert.True(validation.IsValid, string.Join(";", validation.Errors));
            Assert.Equal(5, validation.NextOccurrences.Count);
            var job = await jobs.SaveJobAsync(definition, Ct);
            Assert.False(job.Enabled);
            Assert.Equal(definition.Schedule.Cron, job.Schedule.Cron);
            await jobs.SetJobEnabledAsync(job.Id, true, Ct);
            await jobs.SetJobsActivationAsync(true, Ct);
            var queued = await jobs.RunJobNowAsync(job.Id, "same-key", Ct);
            Assert.Equal(queued.Id, (await jobs.RunJobNowAsync(job.Id, "same-key", Ct)).Id);
            using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(25));
            JobRun run;
            do
            {
                await Task.Delay(100, deadline.Token);
                run = (await jobs.GetJobRunsAsync(job.Id, 0, 10, deadline.Token)).Items.Single(r => r.Id == queued.Id);
            } while (run.Status is JobRunStatus.Running or JobRunStatus.Queued);
            Assert.Equal(JobRunStatus.Succeeded, run.Status);
            Assert.Equal(1, run.RowsRead);
            Assert.Contains("42", run.SourceSnapshot);
            Assert.NotNull(run.Definition);
            Assert.NotNull(run.StartedUtc);
            Assert.NotNull(run.SourceSha256);
            await jobs.SetJobEnabledAsync(job.Id, false, Ct);
            var cancel = await jobs.RunJobNowAsync(job.Id, "cancel", Ct);
            await jobs.CancelJobRunAsync(cancel.Id, Ct);
            Assert.Equal(JobRunStatus.Canceled, (await jobs.GetJobRunsAsync(job.Id, 0, 1, Ct)).Items.Single().Status);
            await jobs.ArchiveJobAsync(job.Id, Ct);
            Assert.Empty(await jobs.ListJobsAsync(ct: Ct));
            Assert.Single(await jobs.ListJobsAsync(true, Ct));
            Assert.Equal(2, (await jobs.GetJobRunsAsync(job.Id, 1, 1, Ct)).Total);
            await jobs.SetJobsActivationAsync(false, Ct);
        }
        finally { Directory.Delete(folder, true); }
    }

    [Theory]
    [InlineData(CSharpDbTransport.Http)]
    [InlineData(CSharpDbTransport.Grpc)]
    public async Task Jobs_RequireTheExistingApiKey(CSharpDbTransport transport)
    {
        string folder = Path.Combine(Path.GetTempPath(), "jobs-auth-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(folder);
        try
        {
            await using var factory = new Factory(Path.Combine(folder, "jobs.db"));
            using var http = new HttpClient(factory.Server.CreateHandler()) { BaseAddress = new("http://localhost"), DefaultRequestVersion = HttpVersion.Version20, DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact };
            await using var client = CSharpDbClient.Create(new() { Transport = transport, Endpoint = "http://localhost", HttpClient = http });
            var jobs = Assert.IsAssignableFrom<ICSharpDbJobsClient>(client);
            await Assert.ThrowsAnyAsync<Exception>(() => jobs.GetJobsStatusAsync(Ct));
            await Assert.ThrowsAnyAsync<Exception>(() => jobs.SetJobsActivationAsync(true, Ct));
            Assert.False((await factory.Services.GetRequiredService<ICSharpDbJobsClient>().GetJobsStatusAsync(Ct)).Activated);
        }
        finally { Directory.Delete(folder, true); }
    }

    internal sealed class Factory(string path) : WebApplicationFactory<Program>
    {
        protected override void ConfigureWebHost(IWebHostBuilder builder)
        {
            builder.UseEnvironment("Development");
            builder.ConfigureLogging(logging => logging.ClearProviders());
            builder.ConfigureServices(services => services.AddHostedService<Shutdown>());
            builder.ConfigureAppConfiguration((_, config) => config.AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["ConnectionStrings:CSharpDB"] = $"Data Source={path}",
                ["CSharpDB:Daemon:Security:Mode"] = "ApiKey",
                ["CSharpDB:Daemon:Security:ApiKey"] = "jobs-test-key",
                ["Logging:LogLevel:Default"] = "Warning"
            }));
        }
    }

    private sealed class Shutdown(ICSharpDbClient client, JobsHostService jobs) : IHostedService
    {
        public Task StartAsync(CancellationToken ct) => Task.CompletedTask;
        public async Task StopAsync(CancellationToken ct) { await jobs.StopAsync(ct); await client.DisposeAsync(); }
    }
}
