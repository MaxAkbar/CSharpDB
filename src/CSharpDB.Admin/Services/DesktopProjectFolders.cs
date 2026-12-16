using System.Collections.Concurrent;
using System.Security.Cryptography;

namespace CSharpDB.Admin.Services;

// Only the token-authenticated desktop endpoint issues folder handles. Browser circuits cannot mint them.
public sealed class DesktopProjectFolders
{
    private readonly ConcurrentDictionary<string,string> _folders = new(StringComparer.Ordinal);
    public string Register(string path)
    {
        string root = Path.GetFullPath(path);
        if (!Directory.Exists(root)) throw new DirectoryNotFoundException();
        string token = Convert.ToHexString(RandomNumberGenerator.GetBytes(32));
        _folders[token] = root;
        return token;
    }
    public string Resolve(string handle) => _folders.TryGetValue(handle, out string? path) ? path :
        throw new InvalidOperationException("Choose a project folder in desktop Studio.");
    public void Release(string handle) => _folders.TryRemove(handle, out _);
}
