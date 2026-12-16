using CSharpDB.Api.Dtos;
using CSharpDB.Api.Helpers;
using CSharpDB.Api.Middleware;
using CSharpDB.Client;
using CSharpDB.Client.Models;
using CSharpDB.Primitives;
using CSharpDB.Sql;

namespace CSharpDB.Api.Endpoints;

public static class SqlEndpoints
{
    public static RouteGroupBuilder MapSqlEndpoints(this RouteGroupBuilder group)
    {
        group.MapPost("/sql/execute", ExecuteSql);
        group.MapPost("/sql/capture", async (ExecuteSqlRequest request, ICSharpDbClient db, CancellationToken ct) =>
        {
            if (db is not ICSharpDbQueryCaptureClient capture) return Results.StatusCode(501);
            CapturedQuery result;
            try { result = await capture.CaptureQueryAsync(request.Sql, ct); }
            catch (InvalidOperationException) { return Results.BadRequest(new { error = "Capture failed or exceeded 100,000 rows or 64 MiB. Narrow the query and try again." }); }
            catch (ArgumentException) { return Results.BadRequest(new { error = "Capture requires a single read query." }); }
            return Results.Stream(async stream =>
            {
                foreach (byte[] chunk in QueryCapture.Encode(result, ct)) await stream.WriteAsync(chunk, ct);
            }, "application/octet-stream");
        });
        return group;
    }

    private static async Task<IResult> ExecuteSql(
        ExecuteSqlRequest req,
        ICSharpDbClient db,
        CancellationToken cancellationToken)
    {
        if (TryRejectStatelessTemporaryTableSql(req.Sql, out IResult rejection))
            return rejection;

        var result = await db.ExecuteSqlAsync(req.Sql, cancellationToken);
        if (result.ErrorCode == ErrorCode.ResourceLimitExceeded)
        {
            throw new CSharpDbException(
                result.ErrorCode.Value,
                result.Error ?? "The SQL execution resource limit was exceeded.");
        }

        var response = ToResponse(result);

        return result.Error is not null
            ? Results.BadRequest(response)
            : Results.Ok(response);
    }

    private static bool TryRejectStatelessTemporaryTableSql(string sql, out IResult rejection)
    {
        rejection = null!;

        try
        {
            foreach (string statementSql in SqlScriptSplitter.SplitExecutableStatements(sql))
            {
                Statement statement = Parser.Parse(statementSql);
                if (!SqlStatementClassifier.IsTemporaryTableStatement(statement))
                    continue;

                rejection = Results.BadRequest(new SqlResultResponse(
                    IsQuery: false,
                    ColumnNames: null,
                    ColumnTypes: null,
                    ColumnNullability: null,
                    Rows: null,
                    RowsAffected: 0,
                    Error: "Temporary table commands require a transaction session when using stateless HTTP. Use BeginTransaction and ExecuteInTransaction for remote temporary table workflows.",
                    ElapsedMs: 0));
                return true;
            }
        }
        catch (CSharpDbException)
        {
            return false;
        }

        return false;
    }

    internal static SqlResultResponse ToResponse(SqlExecutionResult result)
    {
        List<Dictionary<string, object?>>? namedRows = null;
        if (result.IsQuery && result.ColumnNames is not null && result.Rows is not null)
            namedRows = JsonHelper.RowsToNamedDictionaries(result.ColumnNames, result.Rows);

        string? safeError = result.Error is null
            ? null
            : SafeApiErrorPolicy.ProjectResult(result.ErrorCode).PublicDetail;

        return new SqlResultResponse(
            IsQuery: result.IsQuery,
            ColumnNames: result.ColumnNames,
            ColumnTypes: result.ColumnTypes,
            Rows: namedRows,
            RowsAffected: result.RowsAffected,
            Error: safeError,
            ElapsedMs: result.Elapsed.TotalMilliseconds,
            ColumnNullability: result.ColumnNullability,
            Columns: result.Columns?.Select(ToResponse).ToArray(),
            ErrorCode: result.ErrorCode);
    }

    private static ColumnResponse ToResponse(CSharpDB.Client.Models.ColumnDefinition column) => new(
        column.Name,
        column.Type.ToString(),
        column.Nullable,
        column.IsPrimaryKey,
        column.IsIdentity,
        column.IsRowVersion,
        column.Collation,
        column.DefaultSql,
        column.SchemaId,
        column.DeclaredType is null
            ? null
            : new SqlTypeDescriptorResponse(
                column.DeclaredType.Kind.ToString(),
                column.DeclaredType.Length,
                column.DeclaredType.Precision,
                column.DeclaredType.Scale,
                column.DeclaredType.FractionalSecondsPrecision));
}
