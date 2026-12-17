using System.Net;
using CSharpDB.Client.Grpc;
using Grpc.Core;

namespace CSharpDB.Client.Internal;

internal sealed partial class HttpTransportClient : ICSharpDbQueryCaptureClient
{
    public async Task<CapturedQuery> CaptureQueryAsync(string sql, CancellationToken ct = default)
    {
        using var response = await SendAsync(HttpMethod.Post, BuildUri("api/sql/capture"), new { Sql = sql }, ct);
        if (response.StatusCode is HttpStatusCode.NotFound or HttpStatusCode.NotImplemented)
            throw new NotSupportedException(QueryCapture.Unavailable);
        await EnsureSuccessAsync(response, ct);
        await using var stream = await response.Content.ReadAsStreamAsync(ct);
        return await QueryCapture.DecodeAsync(stream, ct);
    }
}

internal sealed partial class GrpcTransportClient : ICSharpDbQueryCaptureClient
{
    public async Task<CapturedQuery> CaptureQueryAsync(string sql, CancellationToken ct = default)
    {
        using var rental = _lease?.TrackCapture();
        using var call = _client.CaptureQuery(new SqlRequest { Sql = sql }, cancellationToken: ct);
        try
        {
            using var stream = new CaptureStream(call.ResponseStream);
            var capture = await QueryCapture.DecodeAsync(stream, ct);
            if (await stream.ReadAsync(new byte[1], ct) != 0) throw new InvalidDataException("Unexpected trailing capture data.");
            return capture;
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.Unimplemented) { throw new NotSupportedException(QueryCapture.Unavailable, ex); }
        catch (RpcException) when (ct.IsCancellationRequested) { throw new OperationCanceledException(ct); }
        catch (RpcException ex) { throw TranslateRpcException(ex); }
    }

    private sealed class CaptureStream(IAsyncStreamReader<CaptureChunk> chunks) : Stream
    {
        private ReadOnlyMemory<byte> _remaining;
        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken ct = default)
        {
            while (_remaining.IsEmpty)
            {
                if (!await chunks.MoveNext(ct)) return 0;
                _remaining = chunks.Current.Data.Memory;
                if (_remaining.Length > QueryCapture.ChunkBytes) throw new InvalidDataException("Oversized capture chunk.");
            }
            int count = Math.Min(buffer.Length, _remaining.Length);
            _remaining[..count].CopyTo(buffer);
            _remaining = _remaining[count..];
            return count;
        }
        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        public override void Flush() { }
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }
}
