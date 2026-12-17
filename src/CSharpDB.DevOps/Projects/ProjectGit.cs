using System.Diagnostics;

namespace CSharpDB.DevOps.Projects;

public sealed record ProjectRevision(string Commit, bool Clean);

// Structured arguments throughout. Credential acquisition belongs to the installed Git client.
public static class ProjectGit
{
    public static async Task<string[]> FilesAsync(string directory, bool untrackedOnly, CancellationToken ct)
    {
        var args = new List<string> { "ls-files", "-z", "--others", "--exclude-standard" };
        if (!untrackedOnly) args.Add("--cached");
        args.AddRange(["--", DatabaseProject.ManifestName, "baseline", "migrations", "checks"]);
        string paths = await RunAsync(directory, args, ct);
        return paths.Split('\0', StringSplitOptions.RemoveEmptyEntries).Where(DatabaseProject.IsProjectFile)
            .Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal).ToArray();
    }

    public static async Task<string> RunAsync(string directory, IReadOnlyList<string> arguments, CancellationToken ct = default, bool preserveWhitespace = false)
    {
        var start = new ProcessStartInfo("git")
        {
            WorkingDirectory = Path.GetFullPath(directory), UseShellExecute = false, CreateNoWindow = true,
            RedirectStandardOutput = true, RedirectStandardError = true, RedirectStandardInput = true
        };
        start.Environment["GIT_TERMINAL_PROMPT"] = "0";
        foreach (string argument in arguments) start.ArgumentList.Add(argument);
        using var process = Process.Start(start) ?? throw new InvalidOperationException("Git could not start.");
        process.StandardInput.Close();
        var stdout = process.StandardOutput.ReadToEndAsync();
        var stderr = process.StandardError.ReadToEndAsync();
        try { await process.WaitForExitAsync(ct); }
        catch (OperationCanceledException) { if (!process.HasExited) process.Kill(entireProcessTree: true); throw; }
        string output = await stdout;
        string error = await stderr;
        if (process.ExitCode != 0)
        {
            string reason = error.Contains("non-fast-forward", StringComparison.OrdinalIgnoreCase) || error.Contains("rejected", StringComparison.OrdinalIgnoreCase)
                ? "The remote rejected the update. Fetch and review the divergent changes."
                : error.Contains("conflict", StringComparison.OrdinalIgnoreCase) || output.Contains("CONFLICT", StringComparison.Ordinal)
                    ? "Resolve checkout conflicts before continuing." : "Check the repository, branch, credentials and working tree.";
            throw new InvalidOperationException($"Git {arguments[0]} failed ({process.ExitCode}). {reason}");
        }
        return preserveWhitespace ? output : output.TrimEnd('\r', '\n');
    }

    public static async Task<ProjectRevision> RevisionAsync(DatabaseProject project, CancellationToken ct)
    {
        try
        {
            string revision = await RunAsync(project.Directory, ["rev-parse", "--verify", "HEAD"], ct);
            // Pin the already loaded inputs to this exact commit, including ignored files and subdirectory projects.
            foreach (var (file, loadedHash) in project.FileHashes)
            {
                var info = await RunAsync(project.Directory, ["ls-tree", revision, "--", file], ct);
                if (!info.StartsWith("100644 blob ", StringComparison.Ordinal) && !info.StartsWith("100755 blob ", StringComparison.Ordinal))
                    return new(revision, false);
                string hash = info.Split(' ', '\t')[2];
                var committed = await RunAsync(project.Directory, ["cat-file", "blob", hash], ct, preserveWhitespace: true);
                if (DatabaseProject.Hash(committed.TrimStart('\uFEFF')) != loadedHash) return new(revision, false);
            }
            string status = await RunAsync(project.Directory, ["status", "--porcelain", "--untracked-files=all", "--",
                DatabaseProject.ManifestName, "baseline", "migrations", "checks"], ct);
            return new(revision, status.Length == 0);
        }
        catch (Exception e) when (e is InvalidOperationException or System.ComponentModel.Win32Exception) { return new("", false); }
    }

    public static async Task<string> WorkspaceAsync(string directory, string action, string value, CancellationToken ct)
    {
        bool branch = action is "branch" or "switch";
        if (branch)
        {
            if (string.IsNullOrWhiteSpace(value) || value.StartsWith('-') || value.StartsWith('@')) throw new ArgumentException("Invalid branch name.");
            await RunAsync(directory, ["check-ref-format", "--branch", value], ct);
        }
        if (action == "stage" && !DatabaseProject.IsProjectFile(value)) throw new ArgumentException("Select a project file to stage.");
        if (action == "commit" && string.IsNullOrWhiteSpace(value)) throw new ArgumentException("Enter a commit message.");
        if (action == "commit")
        {
            string prefix = await RunAsync(directory, ["rev-parse", "--show-prefix"], ct);
            string staged = await RunAsync(directory, ["diff", "--cached", "--name-only", "--no-renames", "-z"], ct);
            if (staged.Split('\0', StringSplitOptions.RemoveEmptyEntries).Any(path =>
                !path.StartsWith(prefix, StringComparison.Ordinal) || !DatabaseProject.IsProjectFile(path[prefix.Length..])))
                throw new InvalidOperationException("The index includes files outside this database project. Review staged changes in Git before committing.");
        }
        if (action == "clone" && !(Path.IsPathFullyQualified(value) && Directory.Exists(value))
            && !(Uri.TryCreate(value, UriKind.Absolute, out var uri) && uri.Scheme is "https" or "ssh" &&
                uri.Query.Length == 0 && uri.Fragment.Length == 0 &&
                (uri.Scheme == "https" ? uri.UserInfo.Length == 0 : !uri.UserInfo.Contains(':'))))
            throw new ArgumentException("Choose a local repository or an HTTPS or SSH remote.");
        string[] args = action switch
        {
            "clone" => ["clone", "--", value, "."],
            "status" => ["status", "--short", "--branch"],
            "diff" => ["diff", "--no-ext-diff", "--no-textconv", "HEAD", "--", "."],
            "branch" => ["switch", "-c", value],
            "switch" => ["switch", "--", value],
            "stage" => ["add", "--", value],
            "commit" => ["commit", "-m", value],
            "pull" => ["pull", "--ff-only"],
            "push" => ["push", "-u", "origin", "HEAD"],
            _ => throw new ArgumentException("Unknown Git action.")
        };
        if (action == "diff")
        {
            // An unborn branch has no HEAD tree. Show the staged diff and working-tree changes separately.
            try { await RunAsync(directory, ["rev-parse", "--verify", "HEAD"], ct); }
            catch (InvalidOperationException)
            {
                string index = await RunAsync(directory, ["diff", "--cached", "--no-ext-diff", "--no-textconv", "--", "."], ct);
                string working = await RunAsync(directory, ["diff", "--no-ext-diff", "--no-textconv", "--", "."], ct);
                return await AppendUntracked(index + Environment.NewLine + working);
            }
        }
        string output = await RunAsync(directory, args, ct);
        if (action != "diff") return output;
        return await AppendUntracked(output);

        async Task<string> AppendUntracked(string text)
        {
            var diff = new System.Text.StringBuilder(text);
            foreach (string path in await FilesAsync(directory, untrackedOnly: true, ct))
            {
                string sql = await File.ReadAllTextAsync(DatabaseProject.SafePath(directory, path), ct);
                diff.AppendLine().AppendLine($"Untracked file: {path}").AppendLine(sql);
            }
            return diff.ToString();
        }
    }
}
