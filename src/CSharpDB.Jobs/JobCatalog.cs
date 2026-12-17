using System.Globalization;
using System.Text.Json;
using CSharpDB.Client;
using CSharpDB.Client.Jobs;
using CSharpDB.Client.Models;

namespace CSharpDB.Jobs;

/// <summary>Called under the runtime gate and the exclusive database scheduler lock.</summary>
internal sealed class JobCatalog(ICSharpDbClient client)
{
    internal static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);
    internal static string Quote(string value) => "'" + value.Replace("'", "''") + "'";

    public async Task<string> InitializeAsync(CancellationToken ct)
    {
        await Sql("CREATE TABLE IF NOT EXISTS __jobs_meta (id TEXT PRIMARY KEY, version INTEGER NOT NULL)", ct);
        var meta = await Sql("SELECT id, version FROM __jobs_meta", ct);
        if (meta.Rows!.Count > 0 && Convert.ToInt32(meta.Rows[0][1], CultureInfo.InvariantCulture) != 1)
            throw new NotSupportedException("This jobs catalog requires a different scheduler version.");
        await Sql("CREATE TABLE IF NOT EXISTS __jobs_definitions (id TEXT PRIMARY KEY, payload TEXT NOT NULL)", ct);
        await Sql("CREATE TABLE IF NOT EXISTS __jobs_schedule (id TEXT PRIMARY KEY, next_utc TEXT)", ct);
        await Sql("CREATE TABLE IF NOT EXISTS __jobs_runs (id TEXT PRIMARY KEY, job_id TEXT NOT NULL, payload TEXT NOT NULL)", ct);
        if (meta.Rows.Count > 0) return (string)meta.Rows[0][0]!;
        string identity = Guid.NewGuid().ToString("N");
        await Sql($"INSERT INTO __jobs_meta VALUES ({Quote(identity)}, 1)", ct);
        return identity;
    }

    public async Task<(List<JobDefinition> Jobs, List<JobRun> Runs)> LoadAsync(CancellationToken ct)
    {
        var jobs = await Sql("SELECT d.payload, s.next_utc FROM __jobs_definitions d LEFT JOIN __jobs_schedule s ON d.id = s.id", ct);
        var runs = await Sql("SELECT payload FROM __jobs_runs", ct);
        return (jobs.Rows!.Select(r => JsonSerializer.Deserialize<JobDefinition>((string)r[0]!, Json)! with
        { NextRunUtc = r[1] is string next ? DateTimeOffset.Parse(next, CultureInfo.InvariantCulture) : null }).ToList(),
            runs.Rows!.Select(r => JsonSerializer.Deserialize<JobRun>((string)r[0]!, Json)!).ToList());
    }

    public async Task SaveAsync(IEnumerable<JobDefinition> jobs, IEnumerable<JobRun> runs, IEnumerable<string>? deleteRuns = null, CancellationToken ct = default)
    {
        var transaction = await client.BeginTransactionAsync(ct);
        try
        {
            async Task Execute(string sql) => Check(await client.ExecuteInTransactionAsync(transaction.TransactionId, sql, ct));
            foreach (var job in jobs)
            {
                await Execute($"DELETE FROM __jobs_definitions WHERE id = {Quote(job.Id)}");
                await Execute($"INSERT INTO __jobs_definitions VALUES ({Quote(job.Id)}, {Quote(JsonSerializer.Serialize(job with { NextRunUtc = null }, Json))})");
                await Execute($"DELETE FROM __jobs_schedule WHERE id = {Quote(job.Id)}");
                await Execute($"INSERT INTO __jobs_schedule VALUES ({Quote(job.Id)}, {(job.NextRunUtc is { } next ? Quote(next.ToUniversalTime().ToString("O")) : "NULL")})");
            }
            foreach (var run in runs)
            {
                await Execute($"DELETE FROM __jobs_runs WHERE id = {Quote(run.Id)}");
                await Execute($"INSERT INTO __jobs_runs VALUES ({Quote(run.Id)}, {Quote(run.JobId)}, {Quote(JsonSerializer.Serialize(run, Json))})");
            }
            foreach (var id in deleteRuns ?? []) await Execute($"DELETE FROM __jobs_runs WHERE id = {Quote(id)}");
            await client.CommitTransactionAsync(transaction.TransactionId, ct);
        }
        catch
        {
            try { await client.RollbackTransactionAsync(transaction.TransactionId, CancellationToken.None); } catch { }
            throw;
        }
    }

    private async Task<SqlExecutionResult> Sql(string sql, CancellationToken ct)
    {
        var result = await client.ExecuteSqlAsync(sql, ct);
        Check(result);
        return result;
    }
    private static void Check(SqlExecutionResult result)
    {
        if (!string.IsNullOrEmpty(result.Error)) throw new InvalidOperationException(result.Error);
    }
}
