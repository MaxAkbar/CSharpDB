using System.Net;
using CSharpDB.Client;
using CSharpDB.DevOps.Projects;

namespace CSharpDB.Daemon.Tests;

public sealed class ProjectDeploymentTransportTests
{
    [Theory]
    [InlineData(CSharpDbTransport.Http)]
    [InlineData(CSharpDbTransport.Grpc)]
    public async Task DeploysAndReadsHistoryAcrossDaemon(CSharpDbTransport transport)
    {
        var ct = TestContext.Current.CancellationToken;
        string folder = Directory.CreateTempSubdirectory("deployment-daemon-").FullName;
        try
        {
            string project = Path.Combine(folder,"checkout");
            DatabaseProject.Initialize(project,["test"]);
            DatabaseProject.SaveDraft(project,"1-schema.sql","CREATE TABLE customers (id INTEGER PRIMARY KEY, name TEXT)");
            await ProjectGit.RunAsync(project,["init"],ct);
            await ProjectGit.RunAsync(project,["add","."],ct);
            await ProjectGit.RunAsync(project,["-c","user.name=Test","-c","user.email=test@localhost","commit","-m","schema"],ct);
            await using var factory = new JobsTransportTests.Factory(Path.Combine(folder,"target.db"));
            using var http = new HttpClient(factory.Server.CreateHandler()) { BaseAddress = new("http://localhost"), DefaultRequestVersion = HttpVersion.Version20, DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact };
            await using var client = CSharpDbClient.Create(new(){Transport=transport,Endpoint="http://localhost",HttpClient=http,ApiKey="jobs-test-key"});
            var plan = await DatabaseDeployment.PlanAsync(project,"test",client,ct:ct);
            Assert.Empty(plan.Blockers);
            var run = await DatabaseDeployment.ApplyAsync(project,"test",client,plan,ct:ct);
            Assert.True(run.Outcome=="Succeeded",run.Error);
            Assert.Equal(run.Id,Assert.Single(await DatabaseDeployment.HistoryAsync(client,plan.Project,"test",ct)).Id);
            Assert.Empty((await DatabaseDeployment.PlanAsync(project,"test",client,ct:ct)).Pending);
        }
        finally
        {
            foreach (string file in Directory.EnumerateFiles(folder, "*", SearchOption.AllDirectories))
                File.SetAttributes(file, FileAttributes.Normal);
            Directory.Delete(folder,true);
        }
    }
}
