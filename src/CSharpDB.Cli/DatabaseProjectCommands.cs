using System.Text.Json;
using CSharpDB.DevOps.Projects;

namespace CSharpDB.Cli;

internal static class DatabaseProjectCommands
{
    private const string Usage = """
        csharpdb project init <folder> [--environments dev,staging]
        csharpdb project validate <folder>
        csharpdb project baseline <folder> --environment <name>
        csharpdb project draft <folder> --file <id-name.sql> --sql <reviewed-file>
        csharpdb deploy plan <folder> --environment <name> [--adopt] --out <plan.json>
        csharpdb deploy apply|adopt <folder> --environment <name> --plan <plan.json> [--ack-destructive] [--out <report.json|html>]
        csharpdb deploy history <folder> --environment <name>
        csharpdb deploy report <folder> --environment <name> --run <id> --out <report.json|html>
        Bind an environment with CSHARPDB_DEPLOY_<NAME>_ADDRESS, _TRANSPORT (direct/http/grpc), and optional _API_KEY.
        """;

    public static async Task<int> Run(string[] args, TextWriter output, TextWriter error, CancellationToken ct)
    {
        try
        {
            if (args.Length < 3) { await error.WriteLineAsync(Usage); return 1; }
            string group = args[0], action = args[1], root = Path.GetFullPath(args[2]);
            var values = new Dictionary<string,string>(StringComparer.Ordinal);
            for (int i = 3; i < args.Length; i++)
            {
                string option = args[i];
                if (option is "--adopt" or "--ack-destructive") values.Add(option, "true");
                else if (option is "--environments" or "--environment" or "--out" or "--file" or "--sql" or "--plan" or "--run"
                    && i + 1 < args.Length) values.Add(option, args[++i]);
                else throw new ArgumentException($"Invalid or incomplete option: {option}.");
            }
            string Required(string key) => values.TryGetValue(key, out string? value) ? value : throw new ArgumentException($"Specify {key}.");
            if (group == "project")
            {
                switch (action)
                {
                    case "init":
                        DatabaseProject.Initialize(root, values.GetValueOrDefault("--environments", "dev,staging").Split(',', StringSplitOptions.TrimEntries));
                        return 0;
                    case "validate":
                        var p = DatabaseProject.Load(root);
                        await DatabaseDeployment.ValidateAsync(p, ct);
                        await output.WriteLineAsync($"Valid project {p.Manifest.ProjectId} · {p.Digest}");
                        return 0;
                    case "draft":
                        DatabaseProject.Load(root);
                        DatabaseProject.SaveDraft(root, Required("--file"), await File.ReadAllTextAsync(Required("--sql"), ct));
                        return 0;
                    case "baseline": break;
                    default: throw new ArgumentException(Usage);
                }
            }
            var project = DatabaseProject.Load(root);
            string env = Required("--environment");
            if (!project.Manifest.Environments.Contains(env)) throw new ArgumentException("Unknown project environment.");
            string prefix = "CSHARPDB_DEPLOY_" + env.ToUpperInvariant() + "_";
            var binding = new DeploymentBinding(Environment.GetEnvironmentVariable(prefix + "TRANSPORT") ?? "direct",
                Environment.GetEnvironmentVariable(prefix + "ADDRESS") ?? throw new ArgumentException($"Configure {prefix}ADDRESS."),
                Environment.GetEnvironmentVariable(prefix + "API_KEY"));
            await using var db = binding.Open();
            if (group == "project")
            {
                await DatabaseDeployment.CaptureBaselineAsync(root, db, ct);
                return 0;
            }
            string? dest = values.GetValueOrDefault("--out");
            string content;
            bool failure = false;
            switch (action)
            {
                case "plan":
                    var plan = await DatabaseDeployment.PlanAsync(root, env, db, values.ContainsKey("--adopt"), ct);
                    content = JsonSerializer.Serialize(plan, DatabaseProject.Json);
                    failure = plan.Blockers.Length > 0;
                    break;
                case "apply":
                case "adopt":
                    var reviewed = JsonSerializer.Deserialize<DeploymentPlan>(await File.ReadAllTextAsync(Required("--plan"), ct), DatabaseProject.Json);
                    if (reviewed is null || reviewed.Adopt != (action == "adopt")) throw new ArgumentException("Review a plan for the requested action.");
                    var run = await DatabaseDeployment.ApplyAsync(root, env, db, reviewed, values.ContainsKey("--ack-destructive"), ct);
                    content = DatabaseDeployment.Report(run, IsHtml(dest));
                    failure = run.Outcome is not ("Succeeded" or "Current");
                    break;
                case "history":
                    content = JsonSerializer.Serialize(await DatabaseDeployment.HistoryAsync(db, project.Manifest.ProjectId, env, ct), DatabaseProject.Json);
                    break;
                case "report":
                    string id = Required("--run");
                    var history = await DatabaseDeployment.HistoryAsync(db, project.Manifest.ProjectId, env, ct);
                    var record = history.SingleOrDefault(x => x.Id == id) ?? throw new ArgumentException("Run not found in this environment.");
                    content = DatabaseDeployment.Report(record, IsHtml(dest));
                    break;
                default: throw new ArgumentException(Usage);
            }
            if (dest is null) await output.WriteLineAsync(content);
            else await File.WriteAllTextAsync(dest, content + Environment.NewLine, ct);
            return failure ? 2 : 0;
        }
        catch (OperationCanceledException) { await error.WriteLineAsync("Canceled."); return 130; }
        catch (Exception e) { await error.WriteLineAsync(e.Message); return 1; }
    }

    private static bool IsHtml(string? path) => string.Equals(Path.GetExtension(path), ".html", StringComparison.OrdinalIgnoreCase);
}
