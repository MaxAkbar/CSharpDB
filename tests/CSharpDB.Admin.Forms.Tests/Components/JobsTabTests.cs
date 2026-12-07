using System.Reflection;
using CSharpDB.Admin.Components.Tabs;
using CSharpDB.Admin.Configuration;
using CSharpDB.Admin.Services;
using CSharpDB.Client;
using CSharpDB.Client.Jobs;
using CSharpDB.Jobs;
using CSharpDB.Primitives;
using Microsoft.AspNetCore.Components;
using Microsoft.AspNetCore.Components.Web;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;

namespace CSharpDB.Admin.Forms.Tests.Components;

public sealed class JobsTabTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task SeededQuery_PreviewsAndSavesDisabled_WithoutStartingJob()
    {
        string folder = Path.Combine(Path.GetTempPath(), "jobs-ui-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(folder);
        try
        {
            var client = CSharpDbClient.Create(new() { DataSource = Path.Combine(folder, "test.db"), Transport = CSharpDbTransport.Direct });
            await client.UpsertSavedQueryAsync("<saved>", "SELECT 1", Ct);
            await using var holder = new DatabaseClientHolder(client, null, null, new AdminHostDatabaseOptions(), DbFunctionRegistry.Empty);
            await using var runtime = new JobsRuntime(client, client.DataSource, "UI test", activationDirectory: folder);
            var activator = new Activator();
            await using var services = new ServiceCollection().AddSingleton(holder).AddSingleton<ICSharpDbJobsClient>(runtime).AddSingleton<IComponentActivator>(activator).BuildServiceProvider();
            await using var renderer = new HtmlRenderer(services, NullLoggerFactory.Instance);
            var tab = new TabManagerService().OpenJobsTab(JobKind.Sql, "<saved>");
            var root = await renderer.Dispatcher.InvokeAsync(() => renderer.RenderComponentAsync<JobsTab>(ParameterView.FromDictionary(new Dictionary<string, object?> { [nameof(JobsTab.Tab)] = tab })));
            await Invoke(renderer, activator.Component, "Preview");
            var html = await renderer.Dispatcher.InvokeAsync(root.ToHtmlString);
            Assert.Contains("Next occurrences (UTC)", html);
            Assert.Contains("&lt;saved&gt;", html);
            Assert.DoesNotContain("<saved>", html);
            await Invoke(renderer, activator.Component, "Save");
            var job = Assert.Single(await runtime.ListJobsAsync(ct: Ct));
            Assert.False(job.Enabled);
            Assert.Equal("<saved>", job.SourceName);
            Assert.Empty((await runtime.GetJobRunsAsync(ct: Ct)).Items);
            Assert.Contains("Job saved disabled", await renderer.Dispatcher.InvokeAsync(root.ToHtmlString));
        }
        finally { Directory.Delete(folder, true); }
    }

    [Fact]
    public async Task DatabaseSwitch_ReleasesOldScheduler_AndRequiresActivationForNewDatabase()
    {
        string folder = Path.Combine(Path.GetTempPath(), "jobs-switch-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(folder);
        try
        {
            string oldPath = Path.Combine(folder, "old.db"), newPath = Path.Combine(folder, "new.db");
            var options = new CSharpDbClientOptions { DataSource = oldPath, Transport = CSharpDbTransport.Direct };
            await using var holder = new DatabaseClientHolder(CSharpDbClient.Create(options), null, options, new AdminHostDatabaseOptions(), DbFunctionRegistry.Empty);
            var host = new JobsHostService(() => { var lease = holder.CaptureClient(); return new(lease.Client, holder.MasterCatalogDataSource, lease.DisposeAsync); }, "Switch test", NullLogger<JobsHostService>.Instance);
            holder.DatabaseChanging += host.SuspendAsync; holder.DatabaseChangeCompleted += host.Resume;
            try
            {
                await holder.UpsertSavedQueryAsync("old", "SELECT 1", Ct);
                await host.SetJobsActivationAsync(true, Ct);
                var old = await host.SaveJobAsync(new() { Name = "old job", SourceName = "old" }, Ct);
                await host.RunJobNowAsync(old.Id, "queued", Ct);
                await holder.SwitchAsync(newPath).WaitAsync(TimeSpan.FromSeconds(10), Ct);
                Assert.False((await host.GetJobsStatusAsync(Ct)).Activated);
                Assert.Empty(await host.ListJobsAsync(ct: Ct));
                using (new FileStream(oldPath + ".jobs.lock", FileMode.Open, FileAccess.ReadWrite, FileShare.None)) { }
                await holder.SwitchAsync(oldPath).WaitAsync(TimeSpan.FromSeconds(10), Ct);
                Assert.True((await host.GetJobsStatusAsync(Ct)).Activated);
                Assert.Equal(JobRunStatus.Queued, (await host.GetJobRunsAsync(ct: Ct)).Items.Single().Status);
            }
            finally { await host.StopAsync(Ct); host.Dispose(); }
        }
        finally { Directory.Delete(folder, true); }
    }

    [Fact]
    public void JobsTab_ReusesWorkspace_AndDoesNotInheritShardRoute()
    {
        var manager = new TabManagerService();
        var query = manager.OpenQueryTab(); query.RouteKeyspace = "Customers"; query.RouteKey = "east";
        var jobs = manager.OpenJobsTab(JobKind.Backup);
        Assert.False(jobs.HasRouteContext);
        var request = jobs.State["JobRequest"];
        Assert.Same(jobs, manager.OpenJobsTab(JobKind.Sql, "query"));
        Assert.NotSame(request, jobs.State["JobRequest"]);
    }

    private static async Task Invoke(HtmlRenderer renderer, JobsTab component, string method)
    {
        await renderer.Dispatcher.InvokeAsync(() => (Task)typeof(JobsTab).GetMethod(method, BindingFlags.NonPublic | BindingFlags.Instance)!.Invoke(component, null)!);
        await renderer.Dispatcher.InvokeAsync(() => typeof(ComponentBase).GetMethod("StateHasChanged", BindingFlags.NonPublic | BindingFlags.Instance)!.Invoke(component, null));
    }
    private sealed class Activator : IComponentActivator
    {
        public JobsTab Component = null!;
        public IComponent CreateInstance(Type type) => type == typeof(JobsTab) ? Component = new() : (IComponent)System.Activator.CreateInstance(type)!;
    }
}
