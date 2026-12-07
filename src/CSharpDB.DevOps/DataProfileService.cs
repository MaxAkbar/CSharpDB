using System.Diagnostics;
using System.Globalization;
using CSharpDB.Client;
using CSharpDB.Client.Models;

namespace CSharpDB.DevOps;

/// <summary>Read-only table profiling. The client query is limited to the requested rows plus one lookahead.</summary>
public sealed class DataProfileService
{
    public async Task<DataProfileReport> ProfileAsync(ICSharpDbClient client, DataProfileOptions options,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(client);
        ArgumentNullException.ThrowIfNull(options);
        if (string.IsNullOrWhiteSpace(options.TableName)) throw new ArgumentException("Choose a table to profile.", nameof(options));
        if (options.MaxRows is < 1 or > 100_000) throw new ArgumentOutOfRangeException(nameof(options), "Row limit must be between 1 and 100,000.");
        if (options.MaxDistinctValues is < 1 or > 1_000) throw new ArgumentOutOfRangeException(nameof(options), "Distinct value limit must be between 1 and 1,000.");
        if (options.TopValueCount is < 1 or > 20) throw new ArgumentOutOfRangeException(nameof(options), "Top value count must be between 1 and 20.");
        ct.ThrowIfCancellationRequested();
        var timer = Stopwatch.StartNew();
        var schema = await client.GetTableSchemaAsync(options.TableName, ct)
            ?? throw new InvalidOperationException($"Table '{options.TableName}' was not found.");
        if (schema.Columns.Count is < 1 or > 256) throw new InvalidOperationException("Profiling supports tables with 1 to 256 columns.");
        string columns = string.Join(", ", schema.Columns.Select(c => SchemaScriptRenderer.Identifier(c.Name)));
        string sql = $"SELECT {columns} FROM {SchemaScriptRenderer.Identifier(schema.TableName)} LIMIT {(options.MaxRows + 1).ToString(CultureInfo.InvariantCulture)};";
        var result = await client.ExecuteSqlAsync(sql, ct);
        ct.ThrowIfCancellationRequested();
        if (result.Error is not null) throw new InvalidOperationException(result.Error);
        if (!result.IsQuery || result.Rows is null) throw new InvalidOperationException("The profiler did not receive a table result.");
        var accumulators = schema.Columns.Select(c => new Accumulator(c, options)).ToArray();
        int examined = Math.Min(options.MaxRows, result.Rows.Count);
        for (int rowIndex = 0; rowIndex < examined; rowIndex++)
        {
            ct.ThrowIfCancellationRequested();
            object?[] row = result.Rows[rowIndex];
            if (row.Length != accumulators.Length) throw new InvalidOperationException("The table schema changed during profiling. Refresh and try again.");
            for (int columnIndex = 0; columnIndex < row.Length; columnIndex++)
                accumulators[columnIndex].Add(row[columnIndex]);
        }
        ColumnProfile[] profiles = accumulators.Select(a => a.Finish(examined)).ToArray();
        ct.ThrowIfCancellationRequested();
        return new(schema.TableName, DateTimeOffset.UtcNow, options.MaxRows, examined,
            result.Rows.Count > options.MaxRows, timer.Elapsed, profiles);
    }

    private sealed class Accumulator(ColumnDefinition column, DataProfileOptions options)
    {
        private readonly Dictionary<string, Frequency> _values = new(
            string.Equals(column.Collation, "NOCASE", StringComparison.OrdinalIgnoreCase) ? StringComparer.OrdinalIgnoreCase : StringComparer.Ordinal);
        private int _nulls, _nonFinite, _empty, _whitespace, _numericCount, _distinctLowerBound;
        private int? _minLength, _maxLength;
        private object? _min, _max;
        private double _mean;
        private string? _frequencyNotice;

        public void Add(object? value)
        {
            if (value is null or DBNull) { _nulls++; return; }
            if (value is string text)
            {
                Length(text.Length);
                if (text.Length == 0) _empty++;
                else if (string.IsNullOrWhiteSpace(text)) _whitespace++;
            }
            else if (value is byte[] bytes) Length(bytes.Length);

            if (column.Type is DbType.Integer or DbType.Decimal or DbType.Real)
            {
                double number = Convert.ToDouble(value, CultureInfo.InvariantCulture);
                if (!double.IsFinite(number)) _nonFinite++;
                else
                {
                    _numericCount++;
                    // Weighted mean avoids overflow in either the sum or (number - mean).
                    _mean = _mean * ((_numericCount - 1.0) / _numericCount) + number / _numericCount;
                    if (_min is null || Compare(value, _min) < 0) _min = value;
                    if (_max is null || Compare(value, _max) > 0) _max = value;
                }
            }
            TrackFrequency(value);
        }

        private int Compare(object left, object right) => column.Type == DbType.Real
            ? Convert.ToDouble(left, CultureInfo.InvariantCulture).CompareTo(Convert.ToDouble(right, CultureInfo.InvariantCulture))
            : Convert.ToDecimal(left, CultureInfo.InvariantCulture).CompareTo(Convert.ToDecimal(right, CultureInfo.InvariantCulture));

        private void Length(int length)
        {
            _minLength = Math.Min(_minLength ?? length, length);
            _maxLength = Math.Max(_maxLength ?? length, length);
        }

        private void TrackFrequency(object value)
        {
            if (_frequencyNotice is not null) return;
            // Do not retain large cell values in the distinct-value map.
            if (value is string { Length: > 1024 } or byte[] { Length: > 512 })
            {
                StopFrequency("Distinct and common values unavailable: a value exceeds the tracking size limit.", _values.Count);
                return;
            }
            string key = value switch
            {
                string text => "s:" + text,
                byte[] bytes => "b:" + Convert.ToHexString(bytes),
                decimal number => "n:" + number.ToString("G29", CultureInfo.InvariantCulture),
                _ => "n:" + Convert.ToString(value, CultureInfo.InvariantCulture),
            };
            if (_values.TryGetValue(key, out Frequency? frequency)) frequency.Count++;
            else if (_values.Count == options.MaxDistinctValues)
                StopFrequency($"More than {options.MaxDistinctValues:N0} distinct values; repeated counts and common values are unavailable.", _values.Count + 1);
            else _values.Add(key, new(Display(value)));
        }

        private void StopFrequency(string notice, int lowerBound)
        {
            _frequencyNotice = notice;
            _distinctLowerBound = lowerBound;
            _values.Clear();
        }

        public ColumnProfile Finish(int rows)
        {
            int? distinct = _frequencyNotice is null ? _values.Count : null;
            return new(column.Name, column.Type.ToString(), column.Collation, _nulls, Percent(_nulls, rows),
                distinct, distinct ?? _distinctLowerBound, distinct is { } count ? rows - _nulls - count : null,
                _frequencyNotice, _min is null ? null : Display(_min), _max is null ? null : Display(_max),
                _numericCount == 0 || !double.IsFinite(_mean) ? null : _mean, _nonFinite, _minLength, _maxLength, _empty, _whitespace,
                _values.Values.OrderByDescending(v => v.Count).ThenBy(v => v.Display, StringComparer.Ordinal)
                    .Take(options.TopValueCount).Select(v => new ProfileValueFrequency(v.Display, v.Count, Percent(v.Count, rows))).ToArray());
        }

        private static double Percent(int count, int rows) => rows == 0 ? 0 : 100.0 * count / rows;
        private static string Display(object value) => value switch
        {
            string text => System.Text.Json.JsonSerializer.Serialize(text.Length > 120 ? text[..120] + "…" : text),
            byte[] bytes => "0x" + Convert.ToHexString(bytes.AsSpan(0, Math.Min(32, bytes.Length))) + (bytes.Length > 32 ? "…" : ""),
            _ => Convert.ToString(value, CultureInfo.InvariantCulture) ?? "",
        };
        private sealed class Frequency(string display) { public string Display { get; } = display; public int Count { get; set; } = 1; }
    }
}
