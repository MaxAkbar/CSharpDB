using System;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading;

namespace CSharpDB.Admin.Desktop;

internal static class DesktopSqlWorkspace
{
    // All Studio processes for this user's profile share scope files.
    internal static object Change(JsonElement request)
    {
        string key = request.GetProperty("key").GetString() ?? "";
        if (key != "snippets" && (key.Length != 64 || !key.All(Uri.IsHexDigit)))
            throw new InvalidDataException("Invalid workspace scope.");
        string directory = Directory.CreateDirectory(Path.Combine(DesktopPaths.BaseDirectory, "SqlWorkspace")).FullName;
        string path = Path.Combine(directory, key + ".json");
        using var mutex = new Mutex(false, @"Local\CSharpDB.Studio.SqlWorkspace." + key);
        try
        {
            try { if (!mutex.WaitOne(TimeSpan.FromSeconds(5))) throw new IOException("Workspace is busy."); }
            catch (AbandonedMutexException) { /* Atomic replacement preserves the previous complete document. */ }
            try
            {
                var current = File.Exists(path) ? JsonSerializer.Deserialize<Entry>(File.ReadAllBytes(path)) : null;
                long version = current?.Version ?? 0;
                if (!request.TryGetProperty("doc", out var doc))
                    return new { version, doc = current?.Doc };
                if (request.GetProperty("version").GetInt64() != version) return new { saved = false };
                string temp = path + ".tmp";
                File.WriteAllBytes(temp, JsonSerializer.SerializeToUtf8Bytes(new Entry(version + 1, doc)));
                File.Move(temp, path, true);
                return new { saved = true };
            }
            finally { mutex.ReleaseMutex(); }
        }
        catch (UnauthorizedAccessException) { throw new IOException("Cannot access the Studio workspace."); }
    }

    private sealed record Entry(long Version, JsonElement Doc);
}
