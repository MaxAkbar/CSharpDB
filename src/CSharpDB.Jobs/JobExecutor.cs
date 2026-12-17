using System.Security.Cryptography;
using System.Text;
using CSharpDB.Client;
using CSharpDB.Client.Jobs;
using CSharpDB.Client.Models;
using CSharpDB.Client.Pipelines;
using CSharpDB.Pipelines.Models;
using CSharpDB.Pipelines.Serialization;
using CSharpDB.Pipelines.Validation;
using CSharpDB.Primitives;

namespace CSharpDB.Jobs;

public interface IJobExecutor
{
    Task<JobRun> ResolveAsync(JobDefinition job, JobRun run, CancellationToken ct);
    Task<JobRun> ExecuteAsync(JobRun run, CancellationToken ct);
}

public sealed class JobExecutor(
    ICSharpDbClient client,
    DbFunctionRegistry? functions = null,
    DbCommandRegistry? commands = null,
    DbExtensionPolicy? callbackPolicy = null) : IJobExecutor
{
    public async Task<JobRun> ResolveAsync(JobDefinition job, JobRun run, CancellationToken ct)
    {
        string snapshot;
        switch (job.Kind)
        {
            case JobKind.Sql:
                snapshot = (await client.GetSavedQueryAsync(job.SourceName, ct)
                    ?? throw new InvalidOperationException($"Saved query '{job.SourceName}' no longer exists.")).SqlText;
                break;
            case JobKind.Pipeline:
                var catalog = new CSharpDbPipelineCatalogClient(client);
                var revision = (await catalog.ListPipelineRevisionsAsync(job.SourceName, 1, ct)).FirstOrDefault()
                    ?? throw new InvalidOperationException($"Pipeline '{job.SourceName}' no longer exists.");
                var package = await catalog.GetPipelineRevisionAsync(job.SourceName, revision.Revision, ct)
                    ?? throw new InvalidOperationException("The selected pipeline revision no longer exists.");
                ValidatePipeline(package);
                snapshot = PipelinePackageSerializer.Serialize(package);
                run = run with { SourceRevision = revision.Revision, PipelineRunId = "job-" + run.Id };
                break;
            case JobKind.Backup:
                ValidateDirectory(job.BackupDirectory);
                string path = Path.Combine(Path.GetFullPath(job.BackupDirectory), $"backup-{run.ScheduledUtc:yyyyMMdd-HHmmss}-{run.Id}.db");
                if (File.Exists(path) || File.Exists(path + ".manifest.json"))
                    throw new IOException("The generated backup path already exists.");
                snapshot = path;
                run = run with { BackupPath = path, ManifestPath = path + ".manifest.json" };
                break;
            default: throw new ArgumentException("Unknown job type.");
        }
        return run with
        {
            Definition = job, SourceSnapshot = snapshot,
            SourceSha256 = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(snapshot)))
        };
    }

    public async Task<JobRun> ExecuteAsync(JobRun run, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        switch (run.Definition!.Kind)
        {
            case JobKind.Sql:
                var sql = await client.ExecuteSqlAsync(run.SourceSnapshot!, ct);
                return run with
                {
                    Status = sql.Error is null ? JobRunStatus.Succeeded : JobRunStatus.Failed,
                    RowsAffected = sql.RowsAffected, RowsRead = sql.Rows?.Count ?? 0, Message = sql.Error
                };
            case JobKind.Pipeline:
                var result = await new CSharpDbPipelineRunner(client, functions, commands, callbackPolicy).RunAsync(new()
                {
                    Package = PipelinePackageSerializer.Deserialize(run.SourceSnapshot!),
                    ExistingRunId = run.PipelineRunId,
                    Mode = PipelineExecutionMode.Run
                }, ct);
                return run with
                {
                    Status = result.Status == PipelineRunStatus.Succeeded ? JobRunStatus.Succeeded
                        : result.Status == PipelineRunStatus.Canceled ? JobRunStatus.Canceled : JobRunStatus.Failed,
                    RowsRead = result.Metrics.RowsRead, RowsAffected = result.Metrics.RowsWritten,
                    RowsRejected = result.Metrics.RowsRejected, Message = result.ErrorSummary
                };
            case JobKind.Backup:
                if (File.Exists(run.BackupPath) || File.Exists(run.ManifestPath))
                    throw new IOException("The backup destination already exists.");
                var backup = await client.BackupAsync(new BackupRequest { DestinationPath = run.BackupPath!, WithManifest = true }, ct);
                return run with
                {
                    Status = backup.ErrorCount == 0 ? JobRunStatus.Succeeded : JobRunStatus.Failed,
                    BackupPath = backup.DestinationPath, ManifestPath = backup.ManifestPath,
                    Message = $"Backup validation: {backup.ErrorCount} errors, {backup.WarningCount} warnings. SHA256: {backup.Sha256}"
                };
            default: throw new ArgumentException("Unknown job type.");
        }
    }

    private void ValidatePipeline(PipelinePackageDefinition package)
    {
        var validation = PipelinePackageValidator.Validate(package);
        if (!validation.IsValid) throw new ArgumentException(string.Join("; ", validation.Errors.Select(e => e.Path + ": " + e.Message)));
        if (package.Source.Kind is PipelineSourceKind.CsvFile or PipelineSourceKind.JsonFile)
        {
            if (!Path.IsPathFullyQualified(package.Source.Path!) || !File.Exists(package.Source.Path))
                throw new ArgumentException("Pipeline source must be an existing absolute file path on the execution host.");
        }
        if (package.Destination.Kind is PipelineDestinationKind.CsvFile or PipelineDestinationKind.JsonFile)
        {
            if (!Path.IsPathFullyQualified(package.Destination.Path!)) throw new ArgumentException("Pipeline destination must be an absolute host path.");
            ValidateDirectory(Path.GetDirectoryName(package.Destination.Path!)!);
        }
        var metadata = PipelineAutomationMetadata.Build(package);
        foreach (var command in metadata.Commands ?? [])
        {
            if (!(commands ?? DbCommandRegistry.Empty).TryGetCommand(command.Name, out var definition))
                throw new ArgumentException($"Host command '{command.Name}' is not registered.");
            ValidateCallback(definition.Descriptor);
        }
        foreach (var function in metadata.ScalarFunctions ?? [])
        {
            if ((functions ?? DbFunctionRegistry.Empty).TryGetScalar(function.Name, function.Arity, out var definition))
                ValidateCallback(definition.Descriptor);
            else if (!DbBuiltInFunctionRegistry.TryGet(function.Name, out var builtin) || !builtin.AcceptsArity(function.Arity))
                throw new ArgumentException($"Host function '{function.Name}/{function.Arity}' is not registered.");
        }
    }

    private void ValidateCallback(DbHostCallbackDescriptor callback)
    {
        var decision = DbExtensionPolicyEvaluator.Evaluate(callback, callbackPolicy ?? DbExtensionPolicies.DefaultHostCallbackPolicy, DbExtensionHostMode.Embedded);
        if (!decision.Allowed) throw new DbCallbackPolicyException(callback, decision);
    }

    private static void ValidateDirectory(string directory)
    {
        if (string.IsNullOrWhiteSpace(directory) || !Path.IsPathFullyQualified(directory) || !Directory.Exists(directory))
            throw new ArgumentException("Select an existing absolute directory on the execution host.");
    }
}
