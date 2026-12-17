using System.Buffers.Binary;
using CSharpDB.Client.Grpc;
using CSharpDB.Client.Internal;
using CSharpDB.Sql;
using Google.Protobuf;

namespace CSharpDB.Client;

public interface ICSharpDbQueryCaptureClient
{
    Task<CapturedQuery> CaptureQueryAsync(string sql, CancellationToken ct = default);
}

public sealed record CapturedQuery(string[] Columns, IReadOnlyList<object?[]> Rows);

public sealed partial class CSharpDbClient : ICSharpDbQueryCaptureClient
{
    public async Task<CapturedQuery> CaptureQueryAsync(string sql, CancellationToken ct = default)
    {
        if (_inner is ICSharpDbQueryCaptureClient remote) return await remote.CaptureQueryAsync(sql, ct);
        if (_inner is not IEngineBackedClient engine) throw new NotSupportedException(QueryCapture.Unavailable);
        ct.ThrowIfCancellationRequested();
        QueryCapture.Validate(sql, ct);
        await using var cursor = await engine.TryOpenForwardOnlyQueryCursorAsync(sql, ct)
            ?? throw new NotSupportedException(QueryCapture.Unavailable);
        var rows = new List<object?[]>();
        long size = QueryCapture.Schema(cursor.ColumnNames).CalculateSize();
        QueryCapture.CheckBounds(0, size);
        while (true)
        {
            var batch = await cursor.ReadNextAsync(1, ct);
            if (batch.Count == 0) break;
            ct.ThrowIfCancellationRequested();
            var row = batch[0];
            size += GrpcValueMapper.ToArray(row).CalculateSize();
            QueryCapture.CheckBounds(rows.Count + 1, size);
            rows.Add(row);
        }
        return new(cursor.ColumnNames, rows);
    }
}

public sealed partial class CSharpDbShardedClient : ICSharpDbQueryCaptureClient
{
    public Task<CapturedQuery> CaptureQueryAsync(string sql, CancellationToken ct = default)
        => _requestRoutedClient.CaptureQueryAsync(sql, ct);

    private sealed partial class RoutedClient : ICSharpDbQueryCaptureClient
    {
        public Task<CapturedQuery> CaptureQueryAsync(string sql, CancellationToken ct = default)
            => QueryCapture.Require(ResolveClient()).CaptureQueryAsync(sql, ct);
    }
}

public static class QueryCapture
{
    public const string Unavailable = "This connection does not support bounded query capture.";
    public const int MaxRows = 100_000;
    public const int MaxBytes = 64 * 1024 * 1024;
    public const int ChunkBytes = 64 * 1024;
    public static ICSharpDbQueryCaptureClient Require(ICSharpDbClient client)
        => client as ICSharpDbQueryCaptureClient ?? throw new NotSupportedException(Unavailable);

    public static void Validate(string sql, CancellationToken ct = default)
    {
        var statements = SqlScriptParser.Parse(sql, cancellationToken: ct);
        if (statements.Count != 1 || statements[0].Statement is not (SelectStatement or CompoundSelectStatement or WithStatement))
            throw new ArgumentException("Capture requires a single SELECT, compound SELECT, or read-only WITH query.");
    }

    public static void CheckBounds(int rows, long bytes)
    {
        if (rows > MaxRows || bytes > MaxBytes)
            throw new InvalidOperationException("Capture exceeds 100,000 rows or 64 MiB. Narrow the query and try again.");
    }

    internal static StringList Schema(string[] columns) => new() { Values = { columns } };

    // A length-prefixed protobuf schema followed by typed rows and a -1 end marker.
    // Framing is independent of transport chunk boundaries, including for large single cells.
    public static IEnumerable<byte[]> Encode(CapturedQuery result, CancellationToken ct)
    {
        IEnumerable<IMessage> Records()
        {
            yield return Schema(result.Columns);
            foreach (var row in result.Rows) yield return GrpcValueMapper.ToArray(row);
        }
        byte[] buffer = new byte[ChunkBytes];
        int used = 0;
        foreach (IMessage? record in Records().Append(null))
        {
            ct.ThrowIfCancellationRequested();
            byte[] payload = record?.ToByteArray() ?? [];
            byte[] length = new byte[4];
            BinaryPrimitives.WriteInt32LittleEndian(length, record is null ? -1 : payload.Length);
            foreach (var piece in new[] { length, payload })
                for (int offset = 0; offset < piece.Length;)
                {
                    int count = Math.Min(piece.Length - offset, buffer.Length - used);
                    Buffer.BlockCopy(piece, offset, buffer, used, count);
                    offset += count;
                    used += count;
                    if (used == buffer.Length)
                    {
                        yield return buffer;
                        buffer = new byte[ChunkBytes];
                        used = 0;
                    }
                }
        }
        if (used > 0) yield return buffer[..used];
    }

    public static async Task<CapturedQuery> DecodeAsync(Stream stream, CancellationToken ct)
    {
        string[]? columns = null;
        var rows = new List<object?[]>();
        long bytes = 0;
        byte[] header = new byte[4];
        while (true)
        {
            await stream.ReadExactlyAsync(header, ct);
            int length = BinaryPrimitives.ReadInt32LittleEndian(header);
            if (length == -1 && columns is not null) return new(columns, rows);
            if (length < 0) throw new InvalidDataException("Invalid query capture frame.");
            bytes += length;
            CheckBounds(columns is null ? 0 : rows.Count + 1, bytes);
            var payload = new byte[length];
            await stream.ReadExactlyAsync(payload, ct);
            if (columns is null) columns = StringList.Parser.ParseFrom(payload).Values.ToArray();
            else
            {
                var row = GrpcValueMapper.ToArray(VariantArray.Parser.ParseFrom(payload));
                if (row.Length != columns.Length) throw new InvalidDataException("Invalid captured row width.");
                rows.Add(row);
            }
        }
    }
}
