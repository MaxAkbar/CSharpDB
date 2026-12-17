namespace CSharpDB.Client.Jobs;

public enum JobKind { Sql, Pipeline, Backup }
public enum JobScheduleKind { Once, Interval, Daily, Weekly, Cron }
public enum JobMisfirePolicy { Skip, CatchUpOnce }
public enum JobRunStatus { Queued, Running, Succeeded, Failed, Canceled, TimedOut, Interrupted, Skipped }

public sealed record JobSchedule
{
    public JobScheduleKind Kind { get; init; } = JobScheduleKind.Daily;
    public string TimeZoneId { get; init; } = TimeZoneInfo.Local.Id;
    public DateTimeOffset AnchorUtc { get; init; } = DateTimeOffset.UtcNow;
    public int IntervalMinutes { get; init; } = 60;
    public int Hour { get; init; } = 2;
    public int Minute { get; init; }
    public DayOfWeek[] Weekdays { get; init; } = [DayOfWeek.Monday];
    public string Cron { get; init; } = "0 2 * * *";
}

public sealed record JobDefinition
{
    public string Id { get; init; } = "";
    public string Name { get; init; } = "";
    public JobKind Kind { get; init; }
    public string SourceName { get; init; } = "";
    public string BackupDirectory { get; init; } = "";
    public JobSchedule Schedule { get; init; } = new();
    public JobMisfirePolicy MisfirePolicy { get; init; }
    public int TimeoutMinutes { get; init; } = 30;
    public bool Enabled { get; init; }
    public bool Archived { get; init; }
    public int Revision { get; init; }
    public DateTimeOffset? NextRunUtc { get; init; }
    public DateTimeOffset UpdatedUtc { get; init; }
}

public sealed record JobRun
{
    public string Id { get; init; } = "";
    public string JobId { get; init; } = "";
    public string JobName { get; init; } = "";
    public string? RequestKey { get; init; }
    public bool Manual { get; init; }
    public JobRunStatus Status { get; init; }
    public DateTimeOffset ScheduledUtc { get; init; }
    public DateTimeOffset? MissedThroughUtc { get; init; }
    public DateTimeOffset? StartedUtc { get; init; }
    public DateTimeOffset? CompletedUtc { get; init; }
    public string Host { get; init; } = "";
    public JobDefinition? Definition { get; init; }
    public string? SourceSnapshot { get; init; }
    public string? SourceSha256 { get; init; }
    public int? SourceRevision { get; init; }
    public string? PipelineRunId { get; init; }
    public string? BackupPath { get; init; }
    public string? ManifestPath { get; init; }
    public long RowsRead { get; init; }
    public long RowsAffected { get; init; }
    public long RowsRejected { get; init; }
    public string? Message { get; init; }
}

public sealed record JobRunPage(IReadOnlyList<JobRun> Items, int Total, int Offset);
public sealed record JobValidation(IReadOnlyList<string> Errors, IReadOnlyList<DateTimeOffset> NextOccurrences)
{
    public bool IsValid => Errors.Count == 0;
}
public sealed record JobsStatus
{
    public bool Supported { get; init; }
    public bool Activated { get; init; }
    public bool Ready { get; init; }
    public string Host { get; init; } = "";
    public string? Message { get; init; }
    public int QueueDepth { get; init; }
    public string? ActiveRunId { get; init; }
    public DateTimeOffset? LastDispatchUtc { get; init; }
    public string? LastError { get; init; }
}
