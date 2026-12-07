using System.Reflection;
using CSharpDB.Admin.Components.Tabs;
using CSharpDB.Admin.Configuration;
using CSharpDB.Admin.Models;
using CSharpDB.Admin.Services;
using CSharpDB.Client;
using CSharpDB.Client.Models;
using CSharpDB.DevOps;
using Microsoft.AspNetCore.Components;
using Microsoft.AspNetCore.Components.Web;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.JSInterop;

namespace CSharpDB.Admin.Forms.Tests.Components;

public sealed class DataProfilerTabTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task SeededTable_RendersLimitedProfile_EscapesValues_AndMarksChangesStale()
    {
        var client = Client();
        await using var holder = Holder(client);
        var activator = new ProfilerActivator();
        var changes = new DatabaseChangeService();
        await using var services = Services(holder, activator, changes);
        await using var renderer = new HtmlRenderer(services, NullLoggerFactory.Instance);
        var root = await renderer.Dispatcher.InvokeAsync(() => renderer.RenderComponentAsync<DataProfilerTab>(Parameters()));
        Assert.Equal("items", Field(activator.Component, "_table"));
        await renderer.Dispatcher.InvokeAsync(() => SetField(activator.Component, "_rowLimit", 1));
        await InvokeAsync(renderer, activator.Component, "ProfileAsync");
        var report = Assert.IsType<DataProfileReport>(Field(activator.Component, "_report"));
        Assert.Equal(1, report.RowsExamined);
        string html = await renderer.Dispatcher.InvokeAsync(root.ToHtmlString);
        Assert.Contains("Limited scan", html);
        Assert.Contains("not a random sample", html);
        Assert.Contains("Common values", html);
        Assert.DoesNotContain("<script>", html);
        Assert.Contains("Export JSON", html);
        await renderer.Dispatcher.InvokeAsync(changes.NotifyChanged);
        Assert.True((bool)Field(activator.Component, "_stale")!);
        html = await renderer.Dispatcher.InvokeAsync(root.ToHtmlString);
        Assert.Contains("Run the profile again", html);

        ((ProfilerProxy)(object)client).Error = "source unavailable";
        await InvokeAsync(renderer, activator.Component, "ProfileAsync");
        Assert.Null(Field(activator.Component, "_report"));
        html = await renderer.Dispatcher.InvokeAsync(root.ToHtmlString);
        Assert.Contains("source unavailable", html);
        Assert.Contains("role=\"alert\"", html);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SlowProfile_CancelsWithoutPartialResults_OnCancelOrClose(bool close)
    {
        var client = Client();
        var proxy = (ProfilerProxy)(object)client;
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        proxy.Read = async ct => { started.TrySetResult(); await Task.Delay(Timeout, ct); return proxy.Result(); };
        await using var holder = Holder(client);
        var activator = new ProfilerActivator();
        await using var services = Services(holder, activator, new());
        await using var renderer = new HtmlRenderer(services, NullLoggerFactory.Instance);
        var root = await renderer.Dispatcher.InvokeAsync(() => renderer.RenderComponentAsync<DataProfilerTab>(Parameters()));
        Task pending = InvokeAsync(renderer, activator.Component, "ProfileAsync");
        await started.Task.WaitAsync(Timeout, Ct);
        await renderer.Dispatcher.InvokeAsync(() =>
        {
            if (close) activator.Component.Dispose();
            else Method(activator.Component, "Cancel").Invoke(activator.Component, null);
        });
        await pending.WaitAsync(Timeout, Ct);
        Assert.Null(Field(activator.Component, "_report"));
        if (!close)
        {
            string html = await renderer.Dispatcher.InvokeAsync(root.ToHtmlString);
            Assert.Contains("Profiling cancelled", html);
            Assert.False((bool)Field(activator.Component, "_loading")!);
        }
    }

    [Fact]
    public async Task DatabaseSwitch_DropsOldResults_EvenIfOldReadIgnoresCancellation()
    {
        var oldClient = Client();
        var newClient = Client();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource<SqlExecutionResult>(TaskCreationOptions.RunContinuationsAsynchronously);
        ((ProfilerProxy)(object)oldClient).Read = _ => { started.TrySetResult(); return release.Task; };
        await using var holder = Holder(oldClient);
        var activator = new ProfilerActivator();
        await using var services = Services(holder, activator, new());
        await using var renderer = new HtmlRenderer(services, NullLoggerFactory.Instance);
        await renderer.Dispatcher.InvokeAsync(() => renderer.RenderComponentAsync<DataProfilerTab>(Parameters()));
        Task pending = InvokeAsync(renderer, activator.Component, "ProfileAsync");
        await started.Task.WaitAsync(Timeout, Ct);
        Task switched = holder.ReplaceClientAsync(newClient, null, null);
        release.SetResult(((ProfilerProxy)(object)oldClient).Result());
        await Task.WhenAll(pending, switched).WaitAsync(Timeout, Ct);
        Assert.Null(Field(activator.Component, "_report"));
    }

    [Fact]
    public void ProfilerTabs_InheritRoute_AndReuseOnlyWithinThatRoute()
    {
        var tabs = new TabManagerService();
        var source = tabs.OpenQueryTab(); source.RouteKeyspace = "Customers"; source.RouteKey = "east";
        var east = tabs.OpenDataProfilerTab("items");
        Assert.Equal("east", east.RouteKey);
        Assert.Equal("items", east.State["ProfilerTable"]);
        Assert.Same(east, tabs.OpenDataProfilerTab());
        object request = east.State["ProfilerRequest"]!;
        Assert.Same(east, tabs.OpenDataProfilerTab("items"));
        Assert.NotSame(request, east.State["ProfilerRequest"]);
        var other = tabs.OpenQueryTab(); other.RouteKeyspace = "Customers"; other.RouteKey = "west";
        var west = tabs.OpenDataProfilerTab();
        Assert.NotSame(east, west);
        Assert.Equal("west", west.RouteKey);
        Assert.Equal("east", east.RouteKey);
    }

    private static ParameterView Parameters() => ParameterView.FromDictionary(new Dictionary<string, object?>
    { [nameof(DataProfilerTab.Tab)] = new TabManagerService().OpenDataProfilerTab("items") });
    private static DatabaseClientHolder Holder(ICSharpDbClient client)
        => new(client, null, null, new AdminHostDatabaseOptions(), CSharpDB.Primitives.DbFunctionRegistry.Create(_ => { }));
    private static ServiceProvider Services(DatabaseClientHolder holder, ProfilerActivator activator, DatabaseChangeService changes)
        => new ServiceCollection().AddSingleton(holder).AddSingleton(changes).AddSingleton<IComponentActivator>(activator)
            .AddSingleton<IJSRuntime, NoJs>().BuildServiceProvider();
    private static object? Field(object component, string name)
        => component.GetType().GetField(name, BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(component);
    private static void SetField(object component, string name, object value)
        => component.GetType().GetField(name, BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(component, value);
    private static MethodInfo Method(object component, string name)
        => component.GetType().GetMethod(name, BindingFlags.Instance | BindingFlags.NonPublic)!;
    private static async Task InvokeAsync(HtmlRenderer renderer, DataProfilerTab component, string name)
    {
        await renderer.Dispatcher.InvokeAsync(() => (Task)Method(component, name).Invoke(component, null)!);
        await renderer.Dispatcher.InvokeAsync(() => typeof(ComponentBase).GetMethod("StateHasChanged", BindingFlags.Instance | BindingFlags.NonPublic)!.Invoke(component, null));
    }
    private static ICSharpDbClient Client() => DispatchProxy.Create<ICSharpDbClient, ProfilerProxy>();
    public class ProfilerProxy : DispatchProxy
    {
        public string? Error;
        public Func<CancellationToken, Task<SqlExecutionResult>>? Read;
        public SqlExecutionResult Result() => new() { IsQuery = true, Rows = [["<script>"], ["two"]], Error = Error };
        protected override object? Invoke(MethodInfo? method, object?[]? args) => method?.Name switch
        {
            "GetTableNamesAsync" => Task.FromResult<IReadOnlyList<string>>(["items"]),
            "GetTableSchemaAsync" => Task.FromResult<TableSchema?>(new() { TableName = "items", Columns = [new() { Name = "value", Type = DbType.Text }] }),
            "ExecuteSqlAsync" => Read?.Invoke((CancellationToken)args![1]!) ?? Task.FromResult(Result()),
            "get_DataSource" => "test.db",
            "DisposeAsync" => ValueTask.CompletedTask,
            _ => throw new InvalidOperationException("Unexpected call: " + method?.Name),
        };
    }
    private sealed class ProfilerActivator : IComponentActivator
    {
        public DataProfilerTab Component { get; private set; } = null!;
        public IComponent CreateInstance(Type type) => type == typeof(DataProfilerTab) ? Component = new() : (IComponent)Activator.CreateInstance(type)!;
    }
    private sealed class NoJs : IJSRuntime
    {
        public ValueTask<TValue> InvokeAsync<TValue>(string identifier, object?[]? args) => ValueTask.FromResult(default(TValue)!);
        public ValueTask<TValue> InvokeAsync<TValue>(string identifier, CancellationToken cancellationToken, object?[]? args) => ValueTask.FromResult(default(TValue)!);
    }
}
