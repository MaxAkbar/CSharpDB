using System.Reflection;
using CSharpDB.Admin.Components.Tabs;
using CSharpDB.Admin.Models;
using CSharpDB.Admin.Services;
using CSharpDB.Client;
using CSharpDB.DevOps;
using Microsoft.AspNetCore.Components;
using Microsoft.AspNetCore.Components.Web;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.JSInterop;

namespace CSharpDB.Admin.Forms.Tests.Components;

public sealed class CompareDeployCompletenessTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(CompareDeployMode.Data, 0)]
    [InlineData(CompareDeployMode.Data, 1)]
    [InlineData(CompareDeployMode.Drift, 0)]
    [InlineData(CompareDeployMode.Drift, 1)]
    public async Task ScriptWorkflow_KeepsPreviewBounded_ConfirmsAllChanges_AndInvalidatesFailedRegeneration(CompareDeployMode mode, int preview)
    {
        string sourcePath = Path.Combine(Path.GetTempPath(), $"csharpdb_compare_ui_{Guid.NewGuid():N}.db");
        try
        {
            await using (var source = CSharpDbClient.Create(new CSharpDbClientOptions { DataSource = sourcePath }))
            {
                Assert.Null((await source.ExecuteSqlAsync("CREATE TABLE customers (id INTEGER PRIMARY KEY, name TEXT);", Ct)).Error);
                Assert.Null((await source.ExecuteSqlAsync("INSERT INTO customers VALUES (1, 'same'), (2, 'update'), (3, 'insert');", Ct)).Error);
            }
            await using var target = await TestDatabaseScope.CreateAsync();
            await target.ExecuteAsync("CREATE TABLE customers (id INTEGER PRIMARY KEY, name TEXT);");
            await target.ExecuteAsync("INSERT INTO customers VALUES (1, 'same'), (2, 'old'), (4, 'delete');");
            var activator = new CompareActivator();
            var modal = new ModalService();
            var service = new CompareDeployAdminService(target.Client);
            await using var services = new ServiceCollection()
                .AddSingleton<IComponentActivator>(activator).AddSingleton(service)
                .AddSingleton<TabManagerService>()
                .AddSingleton<DatabaseChangeService>().AddSingleton<ToastService>().AddSingleton(modal)
                .AddSingleton<IConfiguration>(new ConfigurationBuilder().Build())
                .AddSingleton<IJSRuntime, NoJs>().BuildServiceProvider();
            await using var renderer = new HtmlRenderer(services, NullLoggerFactory.Instance);
            var tab = new TabManagerService().OpenCompareDeployTab(new CompareDeploySeed(mode, "customers", sourcePath));
            var root = await renderer.Dispatcher.InvokeAsync(() => renderer.RenderComponentAsync<CompareDeployTab>(
                ParameterView.FromDictionary(new Dictionary<string, object?> { [nameof(CompareDeployTab.Tab)] = tab })));
            var component = activator.Component;
            Assert.Null(Field(component, "_error"));
            await renderer.Dispatcher.InvokeAsync(() => SetField(component, "_maxPreviewRows", preview));
            await InvokeAsync(mode == CompareDeployMode.Data ? "RunDataCompareAsync" : "RunDriftReportAsync");
            string generateMethod = mode == CompareDeployMode.Data ? "GenerateDataScriptAsync" : "GenerateDriftDataScriptAsync";
            await InvokeAsync(generateMethod);
            Assert.Null(Field(component, "_error"));
            var report = mode == CompareDeployMode.Data ? (DataDiffReport)Field(component, "_dataReport")!
                : ((DriftReport)Field(component, "_driftReport")!).Data[0];
            Assert.Equal(preview, report.Rows.Count);
            string html = await renderer.Dispatcher.InvokeAsync(root.ToHtmlString);
            Assert.Contains($"Showing {preview} of 3 differences", html);
            Assert.True((bool)Field(component, "_scriptCurrent")!);

            string? confirmation = null;
            modal.OnChange += () =>
            {
                if (modal.Current is not { } current) return;
                confirmation = current.Message;
                modal.Respond(true);
            };
            await InvokeAsync("ApplyScriptAsync");
            Assert.Contains("1 insert, 1 update, 1 delete", confirmation);
            Assert.Null(Field(component, "_error"));
            var after = await service.CompareDataAsync(sourcePath, "customers", string.Empty, 0, Ct);
            Assert.False(after.Report.Summary.HasDifferences);

            // Regenerate a valid script, then fail with identical inputs so signature checks cannot mask the stale-state bug.
            await InvokeAsync(generateMethod);
            Assert.True((bool)Field(component, "_scriptCurrent")!);
            await using (var source = CSharpDbClient.Create(new CSharpDbClientOptions { DataSource = sourcePath }))
                Assert.Null((await source.ExecuteSqlAsync("DROP TABLE customers;", Ct)).Error);
            await InvokeAsync(generateMethod);
            Assert.NotNull(Field(component, "_error"));
            Assert.False((bool)Field(component, "_scriptCurrent")!);
            Assert.False((bool)typeof(CompareDeployTab).GetProperty("CanApplyScript", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(component)!);

            async Task InvokeAsync(string name)
            {
                await renderer.Dispatcher.InvokeAsync(() => (Task)typeof(CompareDeployTab)
                    .GetMethod(name, BindingFlags.Instance | BindingFlags.NonPublic)!.Invoke(component, null)!);
                await renderer.Dispatcher.InvokeAsync(() => typeof(ComponentBase)
                    .GetMethod("StateHasChanged", BindingFlags.Instance | BindingFlags.NonPublic)!.Invoke(component, null));
            }
        }
        finally { File.Delete(sourcePath); File.Delete(sourcePath + ".wal"); }
    }

    private static object? Field(CompareDeployTab component, string name)
        => typeof(CompareDeployTab).GetField(name, BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(component);
    private static void SetField(CompareDeployTab component, string name, object value)
        => typeof(CompareDeployTab).GetField(name, BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(component, value);
    private sealed class CompareActivator : IComponentActivator
    {
        public CompareDeployTab Component { get; private set; } = null!;
        public IComponent CreateInstance(Type type) => type == typeof(CompareDeployTab) ? Component = new() : (IComponent)Activator.CreateInstance(type)!;
    }
    private sealed class NoJs : IJSRuntime
    {
        public ValueTask<TValue> InvokeAsync<TValue>(string identifier, object?[]? args) => ValueTask.FromResult(default(TValue)!);
        public ValueTask<TValue> InvokeAsync<TValue>(string identifier, CancellationToken cancellationToken, object?[]? args) => ValueTask.FromResult(default(TValue)!);
    }
}
