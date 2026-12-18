using System.Security.Cryptography;
using System.Text.Json;
using Microsoft.JSInterop;

namespace CSharpDB.Admin.Services;

public sealed record SqlRunEntry(Guid Id, string Sql, DateTimeOffset Started, string Outcome = "", double Milliseconds = 0, int? Rows = null);
public sealed record SqlSnippet(Guid Id, string Name, string Sql);
public sealed record SqlWorkspacePage(SqlRunEntry[] History, SqlSnippet[] Snippets, bool Paused)
{
    public PerformanceMeasurement[] Measurements { get; init; } = [];
}

public interface ISqlWorkspaceStore
{
    event Action<string>? Changed;
    Task<SqlWorkspacePage> ChangeAsync(string scope, string operation, object? value = null);
}

public sealed class SqlWorkspaceStore(IJSRuntime js) : ISqlWorkspaceStore
{
    public event Action<string>? Changed;
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    public static string Scope(string source, string? keyspace, string? key, string? database = null)
    {
        static string Normalize(string source)
        {
            if (Uri.TryCreate(source, UriKind.Absolute, out var uri) && !uri.IsFile)
                return uri.GetComponents(UriComponents.SchemeAndServer | UriComponents.Path, UriFormat.UriEscaped);
            if (Path.IsPathFullyQualified(source))
                return OperatingSystem.IsWindows() ? Path.GetFullPath(source).ToUpperInvariant() : Path.GetFullPath(source);
            return source;
        }
        return Convert.ToHexString(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(new[] { Normalize(source), keyspace, key, database is null ? null : Normalize(database) })));
    }

    public async Task<SqlWorkspacePage> ChangeAsync(string scope, string operation, object? value = null)
    {
        SqlWorkspacePage page;
        try
        {
            await using var reference = await js.InvokeAsync<IJSStreamReference>("sqlWorkspace.change", scope, operation, value);
            await using var stream = await reference.OpenReadStreamAsync(long.MaxValue);
            page = await JsonSerializer.DeserializeAsync<SqlWorkspacePage>(stream, Json)
                ?? throw new IOException("Empty workspace response.");
        }
        catch (JSDisconnectedException ex)
        {
            throw new IOException("Studio lost its connection. Reconnect and check your workspace before retrying.", ex);
        }
        catch (JSException ex)
        {
            throw new IOException("Studio could not access the SQL workspace. Check local storage permissions and available space.", ex);
        }

        if (operation != "read") Changed?.Invoke(scope);
        return page;
    }
}
