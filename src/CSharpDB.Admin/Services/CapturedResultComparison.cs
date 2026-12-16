using CSharpDB.Client;

namespace CSharpDB.Admin.Services;

public sealed record CaptureSlot(string Scope, CapturedQuery Query);
public sealed record ResultDifference(string Change, object?[]? Before, object?[]? After);

public sealed class QueryCaptureSession : IDisposable
{
    private readonly DatabaseClientHolder _holder;
    private readonly object _gate = new();
    private long _baselineVersion, _candidateVersion;
    public event Action? Changed;
    public CaptureSlot? Baseline { get; private set; }
    public CaptureSlot? Candidate { get; private set; }
    public QueryCaptureSession(DatabaseClientHolder holder)
    {
        _holder = holder;
        holder.DatabaseChanged += Clear;
    }
    public long Begin(bool baseline)
    {
        lock (_gate) return baseline ? ++_baselineVersion : ++_candidateVersion;
    }

    public bool Publish(bool baseline, long version, CaptureSlot value)
    {
        lock (_gate)
        {
            if (version != (baseline ? _baselineVersion : _candidateVersion)) return false;
            if (baseline) Baseline = value;
            else Candidate = value;
        }
        Changed?.Invoke();
        return true;
    }

    private void Clear()
    {
        lock (_gate)
        {
            _baselineVersion++;
            _candidateVersion++;
            Baseline = null;
            Candidate = null;
        }
        Changed?.Invoke();
    }
    public void Dispose() { _holder.DatabaseChanged -= Clear; Clear(); }
}

public static class CapturedResultComparison
{
    public static IReadOnlyList<ResultDifference> Compare(CaptureSlot baseline, CaptureSlot candidate,
        IReadOnlyList<string> key, CancellationToken ct = default)
    {
        if (baseline.Scope != candidate.Scope) throw new ArgumentException("Choose captures from the same database and route.");
        var left = baseline.Query;
        var right = candidate.Query;
        var leftNames = Index(left.Columns);
        var rightNames = Index(right.Columns);
        if (leftNames.Count != rightNames.Count || leftNames.Keys.Any(c => !rightNames.ContainsKey(c)))
            throw new ArgumentException("The two results have different column names.");
        var order = left.Columns.Select(c => rightNames[c]).ToArray();
        bool reorder = order.Where((column, i) => column != i).Any();
        var after = reorder ? right.Rows.Select(row => order.Select(i => row[i]).ToArray()).ToArray() : right.Rows;
        int[] indexes = key.Select(c => leftNames.TryGetValue(c, out var i) ? i : throw new ArgumentException("Unknown key column: " + c)).ToArray();
        var all = new RowComparer(Enumerable.Range(0, order.Length).ToArray());
        var changes = new List<ResultDifference>();
        if (indexes.Length > 0)
        {
            var comparer = new RowComparer(indexes);
            var beforeKeys = Unique(left.Rows, comparer, indexes, "Baseline", ct);
            var afterKeys = Unique(after, comparer, indexes, "Candidate", ct);
            foreach (var row in beforeKeys)
            {
                ct.ThrowIfCancellationRequested();
                if (!afterKeys.TryGetValue(row, out var match)) changes.Add(new("Removed", row, null));
                else if (!all.Equals(row, match)) changes.Add(new("Changed", row, match));
            }
            changes.AddRange(afterKeys.Where(row => !beforeKeys.Contains(row)).Select(row => new ResultDifference("Added", null, row)));
        }
        else
        {
            var remaining = new Dictionary<object?[],int>(all);
            foreach (var row in after) remaining[row] = remaining.GetValueOrDefault(row) + 1;
            foreach (var row in left.Rows)
            {
                ct.ThrowIfCancellationRequested();
                int count = remaining.GetValueOrDefault(row);
                if (count == 0) changes.Add(new("Removed", row, null));
                else remaining[row] = count - 1;
            }
            foreach (var (row, count) in remaining)
                for (int i = 0; i < count; i++) changes.Add(new("Added", null, row));
        }
        return changes;
    }

    private static Dictionary<string,int> Index(string[] columns)
    {
        var index = new Dictionary<string,int>(StringComparer.OrdinalIgnoreCase);
        for (int i = 0; i < columns.Length; i++)
            if (!index.TryAdd(columns[i], i)) throw new ArgumentException("Ambiguous result column: " + columns[i] + ". Give duplicate columns distinct aliases.");
        return index;
    }

    private static HashSet<object?[]> Unique(IReadOnlyList<object?[]> rows, RowComparer comparer, int[] key, string side, CancellationToken ct)
    {
        var set = new HashSet<object?[]>(comparer);
        for (int i = 0; i < rows.Count; i++)
        {
            ct.ThrowIfCancellationRequested();
            if (key.Any(k => rows[i][k] is null)) throw new ArgumentException($"{side} row {i + 1} has a null key. Choose another key.");
            if (!set.Add(rows[i])) throw new ArgumentException($"{side} row {i + 1} has a duplicate key. Choose another key.");
        }
        return set;
    }

    public static bool CellEquals(object? a, object? b)
        => a is byte[] bytes && b is byte[] other ? bytes.AsSpan().SequenceEqual(other) : Equals(a, b);

    private sealed class RowComparer(int[] columns) : IEqualityComparer<object?[]>
    {
        public bool Equals(object?[]? a, object?[]? b)
            => ReferenceEquals(a,b) || a is not null && b is not null && columns.All(i => CellEquals(a[i], b[i]));
        public int GetHashCode(object?[] row)
        {
            var hash = new HashCode();
            foreach (int i in columns)
                if (row[i] is byte[] bytes) hash.AddBytes(bytes);
                else hash.Add(row[i]);
            return hash.ToHashCode();
        }
    }
}
