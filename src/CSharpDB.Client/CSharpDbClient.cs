using CSharpDB.Client.Internal;
using CSharpDB.Client.Models;
using CSharpDB.Engine;
using CSharpDB.Observability;
using CSharpDB.Storage.Diagnostics;
using ObservabilityTransport = CSharpDB.Observability.CSharpDbTransport;

namespace CSharpDB.Client;

public sealed partial class CSharpDbClient :
    ICSharpDbDefinitionCatalogReader,
    ICSharpDbClient,
    ICSharpDbObservabilityClient,
    IEngineBackedClient,
    IClientObservabilitySettingsProvider,
    ICSharpDbTableArchiveProgressExporter,
    ICSharpDbTransactionalSnapshotReader,
    ICSharpDbExclusiveSessionProvider,
    ICSharpDbTransactionalSchemaIdentityWriter,
    IScalarProjectionClient
{
    private readonly ICSharpDbClient _inner;

    private CSharpDbClient(ICSharpDbClient inner)
    {
        _inner = inner;
    }

    public static ICSharpDbClient Create(CSharpDbClientOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        return new CSharpDbClient(ClientTransportResolver.Create(options));
    }

    /// <summary>Rents a validated gRPC connection. Dispose the client to return it to the shared pool.</summary>
    public static async ValueTask<ICSharpDbClient> RentAsync(
        CSharpDbClientOptions options, int maxPoolSize = 32, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        return new CSharpDbClient(await GrpcClientPoolRegistry.RentAsync(options, maxPoolSize, ct).ConfigureAwait(false));
    }

    /// <summary>Retires all gRPC pools for an endpoint. Active rentals are disposed on return.</summary>
    public static ValueTask ClearPoolAsync(string endpoint)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpoint);
        return GrpcClientPoolRegistry.ClearAsync(endpoint.Trim());
    }

    /// <summary>Retires all shared gRPC pools.</summary>
    public static ValueTask ClearAllPoolsAsync() => GrpcClientPoolRegistry.ClearAsync();

    public static ICSharpDbShardAdminClient CreateShardAdmin(CSharpDbClientOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        ICSharpDbClient client = ClientTransportResolver.Create(options);
        if (client is ICSharpDbShardAdminClient shardAdminClient)
            return shardAdminClient;

        client.DisposeAsync().AsTask().GetAwaiter().GetResult();
        throw new CSharpDbClientConfigurationException(
            $"Transport '{options.Transport}' does not expose CSharpDB shard-admin APIs.");
    }

    public static ICSharpDbShardDirectoryClient CreateShardDirectoryClient(CSharpDbClientOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        ICSharpDbClient client = ClientTransportResolver.Create(options);
        if (client is ICSharpDbShardDirectoryClient shardDirectoryClient)
            return shardDirectoryClient;

        client.DisposeAsync().AsTask().GetAwaiter().GetResult();
        throw new CSharpDbClientConfigurationException(
            $"Transport '{options.Transport}' does not expose CSharpDB shard-directory APIs.");
    }

    public string DataSource => _inner.DataSource;
    bool IScalarProjectionClient.SupportsScalarProjection
        => _inner is IScalarProjectionClient { SupportsScalarProjection: true };
    ValueTask<ScalarProjectionResult> IScalarProjectionClient.ExecuteScalarProjectionAsync(
        string sql, string? transactionId, CancellationToken cancellationToken)
        => _inner is IScalarProjectionClient { SupportsScalarProjection: true } scalar
            ? scalar.ExecuteScalarProjectionAsync(sql, transactionId, cancellationToken)
            : throw new NotSupportedException("This connection does not support scalar projection.");
    public Task<DefinitionCatalogPage> ReadDefinitionCatalogAsync(string? continuationToken = null, int pageSize = 64, CancellationToken ct = default)
        => _inner is ICSharpDbDefinitionCatalogReader reader
            ? reader.ReadDefinitionCatalogAsync(continuationToken, pageSize, ct)
            : throw new NotSupportedException("This connection does not support definition inspection. Upgrade the server.");
    public bool SupportsTableArchiveExport
        => _inner is ICSharpDbTableArchiveExporter exporter && exporter.SupportsTableArchiveExport;
    public bool SupportsTransactionalSnapshotReads
        => _inner is ICSharpDbTransactionalSnapshotReader reader && reader.SupportsTransactionalSnapshotReads;
    public bool SupportsExclusiveSessions => _inner is ICSharpDbExclusiveSessionProvider { SupportsExclusiveSessions: true };
    public ValueTask<CSharpDbExclusiveSession> OpenExclusiveSessionAsync(CancellationToken ct = default)
        => _inner is ICSharpDbExclusiveSessionProvider provider && provider.SupportsExclusiveSessions
            ? provider.OpenExclusiveSessionAsync(ct)
            : throw new NotSupportedException("This connection does not support exclusive file sessions.");
    public bool SupportsTransactionalSchemaIdentityWrites
        => _inner is ICSharpDbTransactionalSchemaIdentityWriter writer &&
           writer.SupportsTransactionalSchemaIdentityWrites;
    CSharpDbObservabilityOptions? IClientObservabilitySettingsProvider.ObservabilityOptions
        => (_inner as IClientObservabilitySettingsProvider)?.ObservabilityOptions;
    ObservabilityTransport IClientObservabilitySettingsProvider.ObservabilityTransport
        => (_inner as IClientObservabilitySettingsProvider)?.ObservabilityTransport
           ?? ObservabilityTransport.Embedded;

    public Task<DatabaseInfo> GetInfoAsync(CancellationToken ct = default) => _inner.GetInfoAsync(ct);
    public Task<IReadOnlyList<string>> GetTableNamesAsync(CancellationToken ct = default) => _inner.GetTableNamesAsync(ct);
    public Task<TableSchema?> GetTableSchemaAsync(string tableName, CancellationToken ct = default) => _inner.GetTableSchemaAsync(tableName, ct);
    public Task<int> GetRowCountAsync(string tableName, CancellationToken ct = default) => _inner.GetRowCountAsync(tableName, ct);
    public Task<TableBrowseResult> BrowseTableAsync(string tableName, int page = 1, int pageSize = 50, CancellationToken ct = default) => _inner.BrowseTableAsync(tableName, page, pageSize, ct);
    public Task<Dictionary<string, object?>?> GetRowByPkAsync(string tableName, string pkColumn, object pkValue, CancellationToken ct = default) => _inner.GetRowByPkAsync(tableName, pkColumn, pkValue, ct);
    public Task<int> InsertRowAsync(string tableName, Dictionary<string, object?> values, CancellationToken ct = default) => _inner.InsertRowAsync(tableName, values, ct);
    public Task<int> UpdateRowAsync(string tableName, string pkColumn, object pkValue, Dictionary<string, object?> values, CancellationToken ct = default) => _inner.UpdateRowAsync(tableName, pkColumn, pkValue, values, ct);
    public Task<int> DeleteRowAsync(string tableName, string pkColumn, object pkValue, CancellationToken ct = default) => _inner.DeleteRowAsync(tableName, pkColumn, pkValue, ct);
    public Task DropTableAsync(string tableName, CancellationToken ct = default) => _inner.DropTableAsync(tableName, ct);
    public Task RenameTableAsync(string tableName, string newTableName, CancellationToken ct = default) => _inner.RenameTableAsync(tableName, newTableName, ct);
    public Task AddColumnAsync(string tableName, string columnName, DbType type, bool notNull, CancellationToken ct = default) => _inner.AddColumnAsync(tableName, columnName, type, notNull, ct);
    public Task AddColumnAsync(string tableName, string columnName, DbType type, bool notNull, string? collation, CancellationToken ct = default) => _inner.AddColumnAsync(tableName, columnName, type, notNull, collation, ct);
    public Task DropColumnAsync(string tableName, string columnName, CancellationToken ct = default) => _inner.DropColumnAsync(tableName, columnName, ct);
    public Task RenameColumnAsync(string tableName, string oldColumnName, string newColumnName, CancellationToken ct = default) => _inner.RenameColumnAsync(tableName, oldColumnName, newColumnName, ct);
    public Task<IReadOnlyList<IndexSchema>> GetIndexesAsync(CancellationToken ct = default) => _inner.GetIndexesAsync(ct);
    public Task CreateIndexAsync(string indexName, string tableName, string columnName, bool isUnique, CancellationToken ct = default) => _inner.CreateIndexAsync(indexName, tableName, columnName, isUnique, ct);
    public Task CreateIndexAsync(string indexName, string tableName, string columnName, bool isUnique, string? collation, CancellationToken ct = default) => _inner.CreateIndexAsync(indexName, tableName, columnName, isUnique, collation, ct);
    public Task UpdateIndexAsync(string existingIndexName, string newIndexName, string tableName, string columnName, bool isUnique, CancellationToken ct = default) => _inner.UpdateIndexAsync(existingIndexName, newIndexName, tableName, columnName, isUnique, ct);
    public Task UpdateIndexAsync(string existingIndexName, string newIndexName, string tableName, string columnName, bool isUnique, string? collation, CancellationToken ct = default) => _inner.UpdateIndexAsync(existingIndexName, newIndexName, tableName, columnName, isUnique, collation, ct);
    public Task DropIndexAsync(string indexName, CancellationToken ct = default) => _inner.DropIndexAsync(indexName, ct);
    public Task<IReadOnlyList<string>> GetViewNamesAsync(CancellationToken ct = default) => _inner.GetViewNamesAsync(ct);
    public Task<IReadOnlyList<ViewDefinition>> GetViewsAsync(CancellationToken ct = default) => _inner.GetViewsAsync(ct);
    public Task<ViewDefinition?> GetViewAsync(string viewName, CancellationToken ct = default) => _inner.GetViewAsync(viewName, ct);
    public Task<string?> GetViewSqlAsync(string viewName, CancellationToken ct = default) => _inner.GetViewSqlAsync(viewName, ct);
    public Task<ViewBrowseResult> BrowseViewAsync(string viewName, int page = 1, int pageSize = 50, CancellationToken ct = default) => _inner.BrowseViewAsync(viewName, page, pageSize, ct);
    public Task CreateViewAsync(string viewName, string selectSql, CancellationToken ct = default) => _inner.CreateViewAsync(viewName, selectSql, ct);
    public Task UpdateViewAsync(string existingViewName, string newViewName, string selectSql, CancellationToken ct = default) => _inner.UpdateViewAsync(existingViewName, newViewName, selectSql, ct);
    public Task DropViewAsync(string viewName, CancellationToken ct = default) => _inner.DropViewAsync(viewName, ct);
    public Task<IReadOnlyList<TriggerSchema>> GetTriggersAsync(CancellationToken ct = default) => _inner.GetTriggersAsync(ct);
    public Task CreateTriggerAsync(string triggerName, string tableName, TriggerTiming timing, TriggerEvent triggerEvent, string bodySql, CancellationToken ct = default) => _inner.CreateTriggerAsync(triggerName, tableName, timing, triggerEvent, bodySql, ct);
    public Task UpdateTriggerAsync(string existingTriggerName, string newTriggerName, string tableName, TriggerTiming timing, TriggerEvent triggerEvent, string bodySql, CancellationToken ct = default) => _inner.UpdateTriggerAsync(existingTriggerName, newTriggerName, tableName, timing, triggerEvent, bodySql, ct);
    public Task DropTriggerAsync(string triggerName, CancellationToken ct = default) => _inner.DropTriggerAsync(triggerName, ct);
    public Task<IReadOnlyList<SavedQueryDefinition>> GetSavedQueriesAsync(CancellationToken ct = default) => _inner.GetSavedQueriesAsync(ct);
    public Task<SavedQueryDefinition?> GetSavedQueryAsync(string name, CancellationToken ct = default) => _inner.GetSavedQueryAsync(name, ct);
    public Task<SavedQueryDefinition> UpsertSavedQueryAsync(string name, string sqlText, CancellationToken ct = default) => _inner.UpsertSavedQueryAsync(name, sqlText, ct);
    public Task DeleteSavedQueryAsync(string name, CancellationToken ct = default) => _inner.DeleteSavedQueryAsync(name, ct);
    public Task<IReadOnlyList<ProcedureDefinition>> GetProceduresAsync(bool includeDisabled = true, CancellationToken ct = default) => _inner.GetProceduresAsync(includeDisabled, ct);
    public Task<ProcedureDefinition?> GetProcedureAsync(string name, CancellationToken ct = default) => _inner.GetProcedureAsync(name, ct);
    public Task CreateProcedureAsync(ProcedureDefinition definition, CancellationToken ct = default) => _inner.CreateProcedureAsync(definition, ct);
    public Task UpdateProcedureAsync(string existingName, ProcedureDefinition definition, CancellationToken ct = default) => _inner.UpdateProcedureAsync(existingName, definition, ct);
    public Task DeleteProcedureAsync(string name, CancellationToken ct = default) => _inner.DeleteProcedureAsync(name, ct);
    public Task<ProcedureExecutionResult> ExecuteProcedureAsync(string name, IReadOnlyDictionary<string, object?> args, CancellationToken ct = default) => _inner.ExecuteProcedureAsync(name, args, ct);
    public Task<SqlExecutionResult> ExecuteSqlAsync(string sql, CancellationToken ct = default) => _inner.ExecuteSqlAsync(sql, ct);
    public Task<TransactionSessionInfo> BeginTransactionAsync(CancellationToken ct = default) => _inner.BeginTransactionAsync(ct);
    public Task<SqlExecutionResult> ExecuteInTransactionAsync(string transactionId, string sql, CancellationToken ct = default) => _inner.ExecuteInTransactionAsync(transactionId, sql, ct);
    public Task CommitTransactionAsync(string transactionId, CancellationToken ct = default) => _inner.CommitTransactionAsync(transactionId, ct);
    public Task RollbackTransactionAsync(string transactionId, CancellationToken ct = default) => _inner.RollbackTransactionAsync(transactionId, ct);
    public Task<IReadOnlyList<string>> GetCollectionNamesAsync(CancellationToken ct = default) => _inner.GetCollectionNamesAsync(ct);
    public Task<int> GetCollectionCountAsync(string collectionName, CancellationToken ct = default) => _inner.GetCollectionCountAsync(collectionName, ct);
    public Task<CollectionBrowseResult> BrowseCollectionAsync(string collectionName, int page = 1, int pageSize = 50, CancellationToken ct = default) => _inner.BrowseCollectionAsync(collectionName, page, pageSize, ct);
    public Task<System.Text.Json.JsonElement?> GetDocumentAsync(string collectionName, string key, CancellationToken ct = default) => _inner.GetDocumentAsync(collectionName, key, ct);
    public Task PutDocumentAsync(string collectionName, string key, System.Text.Json.JsonElement document, CancellationToken ct = default) => _inner.PutDocumentAsync(collectionName, key, document, ct);
    public Task<bool> DeleteDocumentAsync(string collectionName, string key, CancellationToken ct = default) => _inner.DeleteDocumentAsync(collectionName, key, ct);
    public Task DropCollectionAsync(string collectionName, CancellationToken ct = default) => _inner.DropCollectionAsync(collectionName, ct);
    public Task CheckpointAsync(CancellationToken ct = default) => _inner.CheckpointAsync(ct);
    public Task<BackupResult> BackupAsync(BackupRequest request, CancellationToken ct = default) => _inner.BackupAsync(request, ct);
    public Task<RestoreResult> RestoreAsync(RestoreRequest request, CancellationToken ct = default) => _inner.RestoreAsync(request, ct);
    public Task<ForeignKeyMigrationResult> MigrateForeignKeysAsync(ForeignKeyMigrationRequest request, CancellationToken ct = default) => _inner.MigrateForeignKeysAsync(request, ct);
    public Task<CSharpDB.Client.Models.DatabaseMaintenanceReport> GetMaintenanceReportAsync(CancellationToken ct = default) => _inner.GetMaintenanceReportAsync(ct);
    public Task<ReindexResult> ReindexAsync(ReindexRequest request, CancellationToken ct = default) => _inner.ReindexAsync(request, ct);
    public Task<VacuumResult> VacuumAsync(CancellationToken ct = default) => _inner.VacuumAsync(ct);
    public Task<DatabaseInspectReport> InspectStorageAsync(string? databasePath = null, bool includePages = false, CancellationToken ct = default)
        => InspectStorageAsync(DatabaseInspectionMode.Full, databasePath, includePages, ct);

    public Task<DatabaseInspectReport> InspectStorageAsync(DatabaseInspectionMode mode, string? databasePath = null, bool includePages = false, CancellationToken ct = default) => _inner.InspectStorageAsync(mode, databasePath, includePages, ct);
    public Task<WalInspectReport> CheckWalAsync(string? databasePath = null, CancellationToken ct = default) => _inner.CheckWalAsync(databasePath, ct);
    public Task<PageInspectReport> InspectPageAsync(uint pageId, bool includeHex = false, string? databasePath = null, CancellationToken ct = default) => _inner.InspectPageAsync(pageId, includeHex, databasePath, ct);
    public Task<IndexInspectReport> CheckIndexesAsync(string? databasePath = null, string? indexName = null, int? sampleSize = null, CancellationToken ct = default) => _inner.CheckIndexesAsync(databasePath, indexName, sampleSize, ct);
    public Task<TableArchiveExportResult> ExportTableArchiveAsync(string tableName, string path, CancellationToken ct = default)
        => _inner is ICSharpDbTableArchiveExporter exporter && exporter.SupportsTableArchiveExport
            ? exporter.ExportTableArchiveAsync(tableName, path, ct)
            : throw new CSharpDbClientException("Native table archive export is only available for direct CSharpDB transports.");

    public Task<TableArchiveExportResult> ExportTableArchiveAsync(
        string tableName,
        string path,
        IProgress<TableArchiveExportProgress>? progress,
        CancellationToken ct = default)
        => _inner is ICSharpDbTableArchiveProgressExporter progressExporter && progressExporter.SupportsTableArchiveExport
            ? progressExporter.ExportTableArchiveAsync(tableName, path, progress, ct)
            : ExportTableArchiveAsync(tableName, path, ct);

    public ValueTask DisposeAsync() => _inner.DisposeAsync();

    public ValueTask<TransactionTableSnapshot?> ReadTableSnapshotAsync(
        string transactionId,
        string tableName,
        CancellationToken ct = default)
        => _inner is ICSharpDbTransactionalSnapshotReader reader && reader.SupportsTransactionalSnapshotReads
            ? reader.ReadTableSnapshotAsync(transactionId, tableName, ct)
            : ValueTask.FromResult<TransactionTableSnapshot?>(null);

    public ValueTask<ForwardOnlyQueryCursor?> TryOpenForwardOnlyQueryCursorAsync(
        string transactionId,
        string sql,
        CancellationToken ct = default)
        => _inner is ICSharpDbTransactionalSnapshotReader reader && reader.SupportsTransactionalSnapshotReads
            ? reader.TryOpenForwardOnlyQueryCursorAsync(transactionId, sql, ct)
            : ValueTask.FromResult<ForwardOnlyQueryCursor?>(null);

    public ValueTask ApplyTableSchemaIdentitiesAsync(
        string transactionId,
        string tableName,
        TableSchema identitySource,
        CancellationToken ct = default)
        => _inner is ICSharpDbTransactionalSchemaIdentityWriter writer &&
           writer.SupportsTransactionalSchemaIdentityWrites
            ? writer.ApplyTableSchemaIdentitiesAsync(
                transactionId,
                tableName,
                identitySource,
                ct)
            : ValueTask.FromException(
                new CSharpDbClientException(
                    "Transactional schema identity writes are only available for direct CSharpDB transports."));

    public async ValueTask<ForwardOnlyQueryCursor?> TryOpenForwardOnlyQueryCursorAsync(string sql, CancellationToken ct = default)
    {
        if (_inner is not IEngineBackedClient engineBacked)
            return null;

        return await engineBacked.TryOpenForwardOnlyQueryCursorAsync(sql, ct);
    }

    public ValueTask<Database?> TryGetDatabaseAsync(CancellationToken ct = default)
        => _inner is IEngineBackedClient engineBacked
            ? engineBacked.TryGetDatabaseAsync(ct)
            : ValueTask.FromResult<Database?>(null);
    public ValueTask ReleaseCachedDatabaseAsync(CancellationToken ct = default)
        => _inner is IEngineBackedClient engineBacked
            ? engineBacked.ReleaseCachedDatabaseAsync(ct)
            : ValueTask.CompletedTask;

    public Task<DiagnosticsTopologySnapshot<RuntimeDiagnosticsSnapshot>>
        GetRuntimeDiagnosticsAsync(CancellationToken ct = default)
        => GetObservabilityClient().GetRuntimeDiagnosticsAsync(ct);

    public Task<DiagnosticsTopologySnapshot<
        DiagnosticsValueSnapshot<StorageRuntimeDiagnosticsSnapshot>>>
        GetStorageDiagnosticsAsync(CancellationToken ct = default)
        => GetObservabilityClient().GetStorageDiagnosticsAsync(ct);

    public Task<DiagnosticsTopologySnapshot<
        DiagnosticsValueSnapshot<WalRuntimeDiagnosticsSnapshot>>>
        GetWalDiagnosticsAsync(CancellationToken ct = default)
        => GetObservabilityClient().GetWalDiagnosticsAsync(ct);

    public Task<DiagnosticsTopologySnapshot<DiagnosticsCollectionSnapshot<ActiveQuerySnapshot>>>
        GetActiveQueriesAsync(int maximumRecords, CancellationToken ct = default)
        => GetObservabilityClient().GetActiveQueriesAsync(maximumRecords, ct);

    public Task<DiagnosticsTopologySnapshot<DiagnosticsCollectionSnapshot<RecentQuerySnapshot>>>
        GetRecentQueriesAsync(int maximumRecords, CancellationToken ct = default)
        => GetObservabilityClient().GetRecentQueriesAsync(maximumRecords, ct);

    public Task<DiagnosticsTopologySnapshot<DiagnosticsValueSnapshot<QueryPlanDiagnosticsSnapshot>>>
        GetQueryPlanDiagnosticsAsync(
            OpaqueDiagnosticsId operationId,
            CancellationToken ct = default)
        => GetObservabilityClient().GetQueryPlanDiagnosticsAsync(operationId, ct);

    public Task<DiagnosticsTopologySnapshot<DiagnosticsCollectionSnapshot<SessionDiagnosticsSnapshot>>>
        GetSessionsAsync(int maximumRecords, CancellationToken ct = default)
        => GetObservabilityClient().GetSessionsAsync(maximumRecords, ct);

    public Task<DiagnosticsTopologySnapshot<
        DiagnosticsCollectionSnapshot<MaintenanceOperationSnapshot>>>
        GetActiveMaintenanceOperationsAsync(
            int maximumRecords,
            CancellationToken ct = default)
        => GetObservabilityClient().GetActiveMaintenanceOperationsAsync(
            maximumRecords,
            ct);

    public Task<DiagnosticsTopologySnapshot<
        DiagnosticsCollectionSnapshot<MaintenanceOperationSnapshot>>>
        GetRecentMaintenanceOperationsAsync(
            int maximumRecords,
            CancellationToken ct = default)
        => GetObservabilityClient().GetRecentMaintenanceOperationsAsync(
            maximumRecords,
            ct);

    public Task<DiagnosticsTopologySnapshot<DiagnosticsValueSnapshot<QueryDetailSnapshot>>>
        GetQueryDetailAsync(
            OpaqueDiagnosticsId operationId,
            CancellationToken ct = default)
        => GetObservabilityClient().GetQueryDetailAsync(operationId, ct);

    private ICSharpDbObservabilityClient GetObservabilityClient()
        => _inner as ICSharpDbObservabilityClient ??
           throw new CSharpDbObservabilityNotSupportedException();
}
