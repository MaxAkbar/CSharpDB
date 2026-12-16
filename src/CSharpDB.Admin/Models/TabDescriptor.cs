using CSharpDB.Client;

namespace CSharpDB.Admin.Models;

public enum TabKind
{
    Welcome,
    Query,
    TableData,
    ViewData,
    CollectionData,
    HostCallbacks,
    CodeModules,
    Procedure,
    Pipeline,
    Sharding,
    Observability,
    Storage,
    TableDesigner,
    FormDesigner,
    FormEntry,
    ReportDesigner,
    ReportPreview,
    ImportExport,
    DataModel,
    DataHygiene,
    CompareDeploy,
    DefinitionExplorer,
    DatabaseDocumenter,
    TestDataGenerator,
    DataProfiler,
    Jobs,
    DatabaseProjects,
    PerformanceWorkbench
}

public sealed class TabDescriptor
{
    public string Id { get; }
    public string Title { get; set; }
    public string Icon { get; set; }
    public TabKind Kind { get; }
    public bool Closable { get; }
    public Dictionary<string, object?> State { get; } = new();

    public TabDescriptor(string id, string title, string icon, TabKind kind, bool closable = true)
    {
        Id = id;
        Title = title;
        Icon = icon;
        Kind = kind;
        Closable = closable;
    }

    /// <summary>Get the object name for table, view, collection, and other object-backed tabs.</summary>
    public string? ObjectName
    {
        get => State.TryGetValue("ObjectName", out var v) ? v as string : null;
        set => State["ObjectName"] = value;
    }

    /// <summary>Get/set the SQL text for query tabs.</summary>
    public string? SqlText
    {
        get => State.TryGetValue("SqlText", out var v) ? v as string : null;
        set => State["SqlText"] = value;
    }

    /// <summary>Get/set the serialized QueryDesignerState JSON for designer mode.</summary>
    public string? DesignerStateJson
    {
        get => State.TryGetValue("DesignerStateJson", out var v) ? v as string : null;
        set => State["DesignerStateJson"] = value;
    }

    public string? DataModelStateJson
    {
        get => State.TryGetValue("DataModelStateJson", out var v) ? v as string : null;
        set => State["DataModelStateJson"] = value;
    }

    public string? PipelinePackageJson
    {
        get => State.TryGetValue("PipelinePackageJson", out var v) ? v as string : null;
        set => State["PipelinePackageJson"] = value;
    }

    public string? FormId
    {
        get => State.TryGetValue("FormId", out var v) ? v as string : null;
        set => State["FormId"] = value;
    }

    public string? InitialTableName
    {
        get => State.TryGetValue("InitialTableName", out var v) ? v as string : null;
        set => State["InitialTableName"] = value;
    }

    public string? InitialDataModelSourceName
    {
        get => State.TryGetValue("InitialDataModelSourceName", out var v) ? v as string : null;
        set => State["InitialDataModelSourceName"] = value;
    }

    public DataHygieneSeed? InitialDataHygieneSeed
    {
        get => State.TryGetValue("InitialDataHygieneSeed", out var v) ? v as DataHygieneSeed : null;
        set => State["InitialDataHygieneSeed"] = value;
    }

    public int DataHygieneSeedVersion
    {
        get => State.TryGetValue("DataHygieneSeedVersion", out var v) && v is int version ? version : 0;
        set => State["DataHygieneSeedVersion"] = value;
    }

    public CompareDeploySeed? InitialCompareDeploySeed
    {
        get => State.TryGetValue("InitialCompareDeploySeed", out var v) ? v as CompareDeploySeed : null;
        set => State["InitialCompareDeploySeed"] = value;
    }

    public int CompareDeploySeedVersion
    {
        get => State.TryGetValue("CompareDeploySeedVersion", out var v) && v is int version ? version : 0;
        set => State["CompareDeploySeedVersion"] = value;
    }

    public object? InitialRecordId
    {
        get => State.TryGetValue("InitialRecordId", out var v) ? v : null;
        set => State["InitialRecordId"] = value;
    }

    public string? InitialFormEntryMode
    {
        get => State.TryGetValue("InitialFormEntryMode", out var v) ? v as string : null;
        set => State["InitialFormEntryMode"] = value;
    }

    public string? InitialFilterExpression
    {
        get => State.TryGetValue("InitialFilterExpression", out var v) ? v as string : null;
        set => State["InitialFilterExpression"] = value;
    }

    public IReadOnlyDictionary<string, object?>? InitialFilterParameters
    {
        get => State.TryGetValue("InitialFilterParameters", out var v) ? v as IReadOnlyDictionary<string, object?> : null;
        set => State["InitialFilterParameters"] = value;
    }

    public string? ReportId
    {
        get => State.TryGetValue("ReportId", out var v) ? v as string : null;
        set => State["ReportId"] = value;
    }

    public string? InitialReportSourceKind
    {
        get => State.TryGetValue("InitialReportSourceKind", out var v) ? v as string : null;
        set => State["InitialReportSourceKind"] = value;
    }

    public string? InitialReportSourceName
    {
        get => State.TryGetValue("InitialReportSourceName", out var v) ? v as string : null;
        set => State["InitialReportSourceName"] = value;
    }

    public string? ReportDesignerStateJson
    {
        get => State.TryGetValue("ReportDesignerStateJson", out var v) ? v as string : null;
        set => State["ReportDesignerStateJson"] = value;
    }

    public string? RouteKeyspace
    {
        get => State.TryGetValue("RouteKeyspace", out var v) ? v as string : null;
        set => SetOptionalState("RouteKeyspace", value);
    }

    public string? RouteKey
    {
        get => State.TryGetValue("RouteKey", out var v) ? v as string : null;
        set => SetOptionalState("RouteKey", value);
    }

    public string? RouteShardId
    {
        get => State.TryGetValue("RouteShardId", out var v) ? v as string : null;
        set => SetOptionalState("RouteShardId", value);
    }

    public int? RouteBucket
    {
        get => TryGetIntState("RouteBucket");
        set => SetOptionalState("RouteBucket", value);
    }

    public int? RouteMapVersion
    {
        get => TryGetIntState("RouteMapVersion");
        set => SetOptionalState("RouteMapVersion", value);
    }

    public ulong? RouteToken
    {
        get => TryGetUlongState("RouteToken");
        set => SetOptionalState("RouteToken", value);
    }

    public bool HasRouteContext
        => !string.IsNullOrWhiteSpace(RouteKeyspace)
           && !string.IsNullOrWhiteSpace(RouteKey);

    public CSharpDbRouteContext? RouteContext
        => HasRouteContext
            ? new CSharpDbRouteContext
            {
                Keyspace = RouteKeyspace!,
                Key = RouteKey!,
            }
            : null;

    public void ClearRouteContext()
    {
        State.Remove("RouteKeyspace");
        State.Remove("RouteKey");
        State.Remove("RouteShardId");
        State.Remove("RouteBucket");
        State.Remove("RouteMapVersion");
        State.Remove("RouteToken");
    }

    public void CopyRouteContextFrom(TabDescriptor? source)
    {
        if (source?.HasRouteContext != true)
            return;

        RouteKeyspace = source.RouteKeyspace;
        RouteKey = source.RouteKey;
        RouteShardId = source.RouteShardId;
        RouteBucket = source.RouteBucket;
        RouteMapVersion = source.RouteMapVersion;
        RouteToken = source.RouteToken;
    }

    private int? TryGetIntState(string key)
    {
        if (!State.TryGetValue(key, out var value))
            return null;

        return value switch
        {
            int intValue => intValue,
            long longValue when longValue >= int.MinValue && longValue <= int.MaxValue => (int)longValue,
            _ => null,
        };
    }

    private void SetOptionalState(string key, object? value)
    {
        if (value is null || value is string text && string.IsNullOrWhiteSpace(text))
        {
            State.Remove(key);
            return;
        }

        State[key] = value;
    }

    private ulong? TryGetUlongState(string key)
    {
        if (!State.TryGetValue(key, out var value))
            return null;

        return value switch
        {
            ulong ulongValue => ulongValue,
            long longValue when longValue >= 0 => (ulong)longValue,
            _ => null,
        };
    }
}
