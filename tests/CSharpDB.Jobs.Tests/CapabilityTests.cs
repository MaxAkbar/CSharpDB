using System.Net;
using CSharpDB.Client;
using Microsoft.Extensions.Logging.Abstractions;

namespace CSharpDB.Jobs.Tests;

public sealed class CapabilityTests
{
    [Fact]
    public async Task RemoteStudio_ReportsOlderServerAsUnsupported_WithoutLocalFallback()
    {
        var handler = new OlderServer();
        using var http = new HttpClient(handler);
        await using var client = CSharpDbClient.Create(new() { Transport = CSharpDbTransport.Http, Endpoint = "http://older-server", HttpClient = http });
        var host = new JobsHostService(() => new(client, null), "Studio", NullLogger<JobsHostService>.Instance);
        try
        {
            var status = await host.GetJobsStatusAsync(TestContext.Current.CancellationToken);
            Assert.False(status.Supported);
            Assert.Equal("/api/jobs/status", Assert.Single(handler.Paths));
        }
        finally { await host.StopAsync(CancellationToken.None); host.Dispose(); }
    }

    [Fact]
    public async Task PlainDirectSdk_DoesNotStartScheduler()
    {
        string path = Path.Combine(Path.GetTempPath(), "jobs-capability-" + Guid.NewGuid().ToString("N") + ".db");
        await using var client = CSharpDbClient.Create(new() { Transport = CSharpDbTransport.Direct, DataSource = path });
        Assert.False((await ((ICSharpDbJobsClient)client).GetJobsStatusAsync(TestContext.Current.CancellationToken)).Supported);
        Assert.False(File.Exists(path + ".jobs.lock"));
        Assert.False(File.Exists(path));
    }

    private sealed class OlderServer : HttpMessageHandler
    {
        public List<string> Paths { get; } = [];
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        { Paths.Add(request.RequestUri!.AbsolutePath); return Task.FromResult(new HttpResponseMessage(HttpStatusCode.NotFound)); }
    }
}
