namespace CSharpDB.DevOps;

public sealed class DataProfileOptions
{
    public required string TableName { get; init; }
    public int MaxRows { get; init; } = 10_000;
    public int MaxDistinctValues { get; init; } = 1_000;
    public int TopValueCount { get; init; } = 10;
}

/// <summary>All statistics describe only RowsExamined, excluding the lookahead row.</summary>
public sealed record DataProfileReport(string TableName, DateTimeOffset CapturedUtc, int RowLimit,
    int RowsExamined, bool HasMoreRows, TimeSpan Elapsed, IReadOnlyList<ColumnProfile> Columns);

public sealed record ColumnProfile(
    string Name, string DataType, string? Collation, int NullCount, double NullPercentage,
    int? DistinctCount, int DistinctLowerBound, int? RepeatedValueCount, string? FrequencyNotice,
    string? Minimum, string? Maximum, double? NumericMean, int NonFiniteCount,
    int? MinimumLength, int? MaximumLength, int EmptyStringCount, int WhitespaceOnlyCount,
    IReadOnlyList<ProfileValueFrequency> TopValues);

public sealed record ProfileValueFrequency(string Value, int Count, double Percentage);
