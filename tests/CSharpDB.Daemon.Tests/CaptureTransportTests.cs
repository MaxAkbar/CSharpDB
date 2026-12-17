using System.Net;
using CSharpDB.Client;

namespace CSharpDB.Daemon.Tests;

public sealed class CaptureTransportTests
{
    private sealed class MissingCaptureEndpoint : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
        {
            if (request.RequestUri!.AbsolutePath == "/api/sql/capture")
                return Task.FromResult(new HttpResponseMessage(HttpStatusCode.NotFound));
            var response = new HttpResponseMessage(HttpStatusCode.OK) { Version = HttpVersion.Version20, Content = new ByteArrayContent([]) };
            response.Content.Headers.ContentType = new("application/grpc");
            response.Headers.Add("grpc-status","12");
            return Task.FromResult(response);
        }
    }

    [Theory]
    [InlineData(CSharpDbTransport.Http)]
    [InlineData(CSharpDbTransport.Grpc)]
    public async Task MissingEndpointReportsCapabilityUnavailable(CSharpDbTransport transport)
    {
        using var http = new HttpClient(new MissingCaptureEndpoint());
        await using var client = CSharpDbClient.Create(new(){Transport = transport, Endpoint="http://old.test", HttpClient=http});
        await Assert.ThrowsAsync<NotSupportedException>(() => QueryCapture.Require(client).CaptureQueryAsync("SELECT 1",TestContext.Current.CancellationToken));
    }

    [Theory]
    [InlineData(CSharpDbTransport.Http)]
    [InlineData(CSharpDbTransport.Grpc)]
    public async Task ReadsSingleResultAndRejectsWritesAndUnauthenticatedCalls(CSharpDbTransport transport)
    {
        var ct = TestContext.Current.CancellationToken;
        string folder = Directory.CreateTempSubdirectory("capture-").FullName;
        try
        {
            await using var factory = new JobsTransportTests.Factory(Path.Combine(folder,"capture.db"));
            using var http = new HttpClient(factory.Server.CreateHandler()) { BaseAddress = new("http://localhost"), DefaultRequestVersion = HttpVersion.Version20, DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact };
            await using var client = CSharpDbClient.Create(new(){Transport=transport,Endpoint="http://localhost",HttpClient=http,ApiKey="jobs-test-key"});
            var capture = QueryCapture.Require(client);
            var blob = new string('a',100000);
            var result = await capture.CaptureQueryAsync($"WITH data AS (SELECT '{blob}' AS value) SELECT value FROM data UNION ALL SELECT 'two'",ct);
            Assert.Equal(blob, result.Rows[0][0]);
            Assert.Equal("two", result.Rows[1][0]);
            await Assert.ThrowsAnyAsync<Exception>(() => capture.CaptureQueryAsync("SELECT 1; CREATE TABLE forbidden(id INTEGER);",ct));
            Assert.DoesNotContain("forbidden",await client.GetTableNamesAsync(ct));
            await using var unauth = CSharpDbClient.Create(new(){Transport=transport,Endpoint="http://localhost",HttpClient=http});
            await Assert.ThrowsAnyAsync<Exception>(() => QueryCapture.Require(unauth).CaptureQueryAsync("SELECT 1",ct));
        }
        finally { Directory.Delete(folder,true); }
    }
}
