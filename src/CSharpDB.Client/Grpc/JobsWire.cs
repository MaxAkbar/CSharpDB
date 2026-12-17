using System.Globalization;
using CSharpDB.Client.Jobs;
namespace CSharpDB.Client.Grpc;

/// <summary>Typed jobs protocol mapping shared by SDK and daemon.</summary>
public static class JobsWire
{
    private static DateTimeOffset Date(string value) => DateTimeOffset.Parse(value, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind);
    public static JobScheduleMessage ToMessage(JobSchedule value) => new()
    {
        Kind = (int)value.Kind,
        TimeZoneId = value.TimeZoneId,
        AnchorUtc = value.AnchorUtc.ToString("O"),
        IntervalMinutes = value.IntervalMinutes,
        Hour = value.Hour,
        Minute = value.Minute,
        Weekdays = { value.Weekdays.Select(d => (int)d) },
        Cron = value.Cron,
    };
    public static JobSchedule ToModel(JobScheduleMessage value) => new()
    {
        Kind = (JobScheduleKind)value.Kind,
        TimeZoneId = value.TimeZoneId,
        AnchorUtc = Date(value.AnchorUtc),
        IntervalMinutes = value.IntervalMinutes,
        Hour = value.Hour,
        Minute = value.Minute,
        Weekdays = value.Weekdays.Select(d => (DayOfWeek)d).ToArray(),
        Cron = value.Cron,
    };
    public static JobDefinitionMessage ToMessage(JobDefinition value) => new()
    {
        Id = value.Id,
        Name = value.Name,
        Kind = (int)value.Kind,
        SourceName = value.SourceName,
        BackupDirectory = value.BackupDirectory,
        Schedule = ToMessage(value.Schedule),
        MisfirePolicy = (int)value.MisfirePolicy,
        TimeoutMinutes = value.TimeoutMinutes,
        Enabled = value.Enabled,
        Archived = value.Archived,
        Revision = value.Revision,
        NextRunUtc = value.NextRunUtc?.ToString("O") ?? "",
        UpdatedUtc = value.UpdatedUtc.ToString("O"),
    };
    public static JobDefinition ToModel(JobDefinitionMessage value) => new()
    {
        Id = value.Id,
        Name = value.Name,
        Kind = (JobKind)value.Kind,
        SourceName = value.SourceName,
        BackupDirectory = value.BackupDirectory,
        Schedule = ToModel(value.Schedule ?? throw new ArgumentException("Schedule is required.")),
        MisfirePolicy = (JobMisfirePolicy)value.MisfirePolicy,
        TimeoutMinutes = value.TimeoutMinutes,
        Enabled = value.Enabled,
        Archived = value.Archived,
        Revision = value.Revision,
        NextRunUtc = string.IsNullOrEmpty(value.NextRunUtc) ? null : Date(value.NextRunUtc),
        UpdatedUtc = Date(value.UpdatedUtc),
    };
    public static JobRunMessage ToMessage(JobRun value) => new()
    {
        Id = value.Id,
        JobId = value.JobId,
        JobName = value.JobName,
        RequestKey = value.RequestKey ?? "",
        Manual = value.Manual,
        Status = (int)value.Status,
        ScheduledUtc = value.ScheduledUtc.ToString("O"),
        MissedThroughUtc = value.MissedThroughUtc?.ToString("O") ?? "",
        StartedUtc = value.StartedUtc?.ToString("O") ?? "",
        CompletedUtc = value.CompletedUtc?.ToString("O") ?? "",
        Host = value.Host,
        Definition = value.Definition is null ? null : ToMessage(value.Definition),
        SourceSnapshot = value.SourceSnapshot ?? "",
        SourceSha256 = value.SourceSha256 ?? "",
        SourceRevision = value.SourceRevision,
        PipelineRunId = value.PipelineRunId ?? "",
        BackupPath = value.BackupPath ?? "",
        ManifestPath = value.ManifestPath ?? "",
        RowsRead = value.RowsRead,
        RowsAffected = value.RowsAffected,
        RowsRejected = value.RowsRejected,
        Message = value.Message ?? "",
    };
    public static JobRun ToModel(JobRunMessage value) => new()
    {
        Id = value.Id,
        JobId = value.JobId,
        JobName = value.JobName,
        RequestKey = string.IsNullOrEmpty(value.RequestKey) ? null : value.RequestKey,
        Manual = value.Manual,
        Status = (JobRunStatus)value.Status,
        ScheduledUtc = Date(value.ScheduledUtc),
        MissedThroughUtc = string.IsNullOrEmpty(value.MissedThroughUtc) ? null : Date(value.MissedThroughUtc),
        StartedUtc = string.IsNullOrEmpty(value.StartedUtc) ? null : Date(value.StartedUtc),
        CompletedUtc = string.IsNullOrEmpty(value.CompletedUtc) ? null : Date(value.CompletedUtc),
        Host = value.Host,
        Definition = value.Definition is null ? null : ToModel(value.Definition),
        SourceSnapshot = string.IsNullOrEmpty(value.SourceSnapshot) ? null : value.SourceSnapshot,
        SourceSha256 = string.IsNullOrEmpty(value.SourceSha256) ? null : value.SourceSha256,
        SourceRevision = value.SourceRevision,
        PipelineRunId = string.IsNullOrEmpty(value.PipelineRunId) ? null : value.PipelineRunId,
        BackupPath = string.IsNullOrEmpty(value.BackupPath) ? null : value.BackupPath,
        ManifestPath = string.IsNullOrEmpty(value.ManifestPath) ? null : value.ManifestPath,
        RowsRead = value.RowsRead,
        RowsAffected = value.RowsAffected,
        RowsRejected = value.RowsRejected,
        Message = string.IsNullOrEmpty(value.Message) ? null : value.Message,
    };
    public static JobsStatusMessage ToMessage(JobsStatus value) => new()
    {
        Supported = value.Supported,
        Activated = value.Activated,
        Ready = value.Ready,
        Host = value.Host,
        Message = value.Message ?? "",
        QueueDepth = value.QueueDepth,
        ActiveRunId = value.ActiveRunId ?? "",
        LastDispatchUtc = value.LastDispatchUtc?.ToString("O") ?? "",
        LastError = value.LastError ?? "",
    };
    public static JobsStatus ToModel(JobsStatusMessage value) => new()
    {
        Supported = value.Supported,
        Activated = value.Activated,
        Ready = value.Ready,
        Host = value.Host,
        Message = string.IsNullOrEmpty(value.Message) ? null : value.Message,
        QueueDepth = value.QueueDepth,
        ActiveRunId = string.IsNullOrEmpty(value.ActiveRunId) ? null : value.ActiveRunId,
        LastDispatchUtc = string.IsNullOrEmpty(value.LastDispatchUtc) ? null : Date(value.LastDispatchUtc),
        LastError = string.IsNullOrEmpty(value.LastError) ? null : value.LastError,
    };
    public static JobRunPageMessage ToMessage(JobRunPage value) => new() { Items = { value.Items.Select(ToMessage) }, Total = value.Total, Offset = value.Offset };
    public static JobRunPage ToModel(JobRunPageMessage value) => new(value.Items.Select(ToModel).ToArray(), value.Total, value.Offset);
    public static JobValidationMessage ToMessage(JobValidation value) => new() { Errors = { value.Errors }, NextOccurrences = { value.NextOccurrences.Select(d => d.ToString("O")) } };
    public static JobValidation ToModel(JobValidationMessage value) => new(value.Errors.ToArray(), value.NextOccurrences.Select(Date).ToArray());
}
