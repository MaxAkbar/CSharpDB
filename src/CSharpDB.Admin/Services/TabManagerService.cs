using CSharpDB.Admin.Models;
using System.Text.Json;

namespace CSharpDB.Admin.Services;

public sealed class TabManagerService
{
    private readonly List<TabDescriptor> _tabs = new();
    private int _queryCounter;
    private int _formDesignerCounter;
    private int _reportDesignerCounter;

    public IReadOnlyList<TabDescriptor> Tabs => _tabs;
    public TabDescriptor? ActiveTab { get; private set; }

    public event Action? StateChanged;

    public TabManagerService()
    {
        // Open the welcome tab by default
        var welcome = new TabDescriptor("welcome", "Welcome", "bi-house-door", TabKind.Welcome, closable: false);
        _tabs.Add(welcome);
        ActiveTab = welcome;
    }

    public void OpenTab(TabDescriptor tab)
        => OpenTabCore(tab, inheritRoute: true);

    private void OpenTabCore(TabDescriptor tab, bool inheritRoute)
    {
        if (inheritRoute) ApplyInheritedRouteContext(tab);

        // Deduplicate: if a tab with this ID already exists, just activate it
        var existing = _tabs.FirstOrDefault(t => t.Id == tab.Id);
        if (existing is not null)
        {
            if (CanInheritRouteContext(existing.Kind) && tab.HasRouteContext)
                existing.CopyRouteContextFrom(tab);

            ActivateTab(existing.Id);
            return;
        }

        _tabs.Add(tab);
        ActiveTab = tab;
        StateChanged?.Invoke();
    }

    private void ApplyInheritedRouteContext(TabDescriptor tab)
    {
        if (!CanInheritRouteContext(tab.Kind))
            return;

        tab.CopyRouteContextFrom(ActiveTab);
    }

    private static bool CanInheritRouteContext(TabKind kind)
        => kind is TabKind.Query
            or TabKind.TableData
            or TabKind.ViewData
            or TabKind.CollectionData
            or TabKind.Pipeline
            or TabKind.FormDesigner
            or TabKind.FormEntry
            or TabKind.ReportDesigner
            or TabKind.ReportPreview
            or TabKind.ImportExport
            or TabKind.DataModel
            or TabKind.DataHygiene
            or TabKind.DefinitionExplorer
            or TabKind.DatabaseDocumenter
            or TabKind.TestDataGenerator
            or TabKind.PerformanceWorkbench
            or TabKind.DataProfiler;

    public TabDescriptor OpenPerformanceWorkbench(string? sql = null, TabDescriptor? source = null)
    {
        source ??= ActiveTab;
        var existing = _tabs.LastOrDefault(t => t.Kind == TabKind.PerformanceWorkbench
            && t.RouteKeyspace == source?.RouteKeyspace && t.RouteKey == source?.RouteKey
            && (sql == null || t.SqlText == sql));
        if (existing is not null)
        {
            ActivateTab(existing.Id);
            return existing;
        }

        var tab = new TabDescriptor($"performance:{Guid.NewGuid():N}", "Performance Workbench", "bi-speedometer2", TabKind.PerformanceWorkbench)
        {
            SqlText = sql ?? ""
        };
        tab.CopyRouteContextFrom(source);
        OpenTabCore(tab, inheritRoute: false);
        return tab;
    }

    public TabDescriptor OpenDataProfilerTab(string? table = null)
    {
        var tab = _tabs.FirstOrDefault(t => t.Kind == TabKind.DataProfiler
            && t.RouteKeyspace == ActiveTab?.RouteKeyspace && t.RouteKey == ActiveTab?.RouteKey)
            ?? new TabDescriptor($"profiler:{Guid.NewGuid():N}", "Data Profiler", "bi-bar-chart", TabKind.DataProfiler);
        if (table is not null)
        {
            tab.State["ProfilerTable"] = table;
            tab.State["ProfilerRequest"] = new object();
        }
        OpenTab(tab);
        return tab;
    }

    public void OpenDatabaseProjects(string? draft = null)
    {
        var tab = _tabs.FirstOrDefault(t => t.Kind == TabKind.DatabaseProjects)
            ?? new TabDescriptor("database-projects", "Database Projects", "bi-folder", TabKind.DatabaseProjects);
        if (draft is not null) tab.State["MigrationDraft"] = draft;
        OpenTab(tab);
    }

    public TabDescriptor OpenJobsTab(CSharpDB.Client.Jobs.JobKind? kind = null, string? sourceName = null, string? backupDirectory = null)
    {
        var tab = _tabs.FirstOrDefault(t => t.Kind == TabKind.Jobs)
            ?? new TabDescriptor("jobs", "Jobs & Scheduling", "bi-calendar-check", TabKind.Jobs);
        if (kind is not null)
        {
            tab.State["JobDraft"] = new CSharpDB.Client.Jobs.JobDefinition
            { Kind = kind.Value, SourceName = sourceName ?? "", BackupDirectory = backupDirectory ?? "", Name = sourceName is null ? "Database backup" : sourceName + " schedule" };
            tab.State["JobRequest"] = new object();
        }
        OpenTab(tab);
        return tab;
    }

    public TabDescriptor OpenTestDataGeneratorTab(string? table = null)
    {
        var tab = _tabs.FirstOrDefault(t => t.Kind == TabKind.TestDataGenerator
            && t.RouteKeyspace == ActiveTab?.RouteKeyspace && t.RouteKey == ActiveTab?.RouteKey)
            ?? new TabDescriptor($"datagen:{Guid.NewGuid():N}", "Test Data Generator", "bi-dice-5", TabKind.TestDataGenerator);
        if (table is not null)
        {
            tab.State["GeneratorTable"] = table;
            tab.State["GeneratorRequest"] = new object();
        }
        OpenTab(tab);
        return tab;
    }

    public TabDescriptor OpenDatabaseDocumenterTab(string? table = null)
    {
        var tab = _tabs.FirstOrDefault(t => t.Kind == TabKind.DatabaseDocumenter
            && t.RouteKeyspace == ActiveTab?.RouteKeyspace && t.RouteKey == ActiveTab?.RouteKey)
            ?? new TabDescriptor($"documenter:{Guid.NewGuid():N}", "Database Documenter", "bi-book", TabKind.DatabaseDocumenter);
        if (table is not null)
        {
            tab.State["DocumenterTable"] = table;
            tab.State["DocumenterRequest"] = new object();
        }
        OpenTab(tab);
        return tab;
    }

    public TabDescriptor OpenDefinitionExplorerTab(string? table = null, string? column = null,
        CSharpDB.DevOps.ColumnChangeKind change = CSharpDB.DevOps.ColumnChangeKind.Rename)
    {
        var tab = GetDefinitionExplorerTab();
        if (table is not null)
            tab.State["DefinitionSeed"] = new DefinitionExplorerSeed(table, column, change);
        OpenTab(tab);
        return tab;
    }

    public TabDescriptor OpenDefinitionObjectTab(string definitionId, string view = "Definition", string? column = null)
        => OpenDefinitionSeed(new DefinitionObjectSeed(definitionId, view, column));

    public TabDescriptor OpenDefinitionReferencesTab(string table, string? column = null)
        => OpenDefinitionSeed(new DefinitionObjectSeed(null, "Used by", column, table));

    private TabDescriptor OpenDefinitionSeed(DefinitionObjectSeed seed)
    {
        var tab = GetDefinitionExplorerTab();
        tab.State["DefinitionSeed"] = seed;
        OpenTab(tab);
        return tab;
    }

    private TabDescriptor GetDefinitionExplorerTab() => _tabs.FirstOrDefault(t => t.Kind == TabKind.DefinitionExplorer
        && t.RouteKeyspace == ActiveTab?.RouteKeyspace && t.RouteKey == ActiveTab?.RouteKey)
        ?? new TabDescriptor($"definitions:{Guid.NewGuid():N}", "SQL Search & Dependencies", "bi-search", TabKind.DefinitionExplorer);

    public TabDescriptor OpenSavedDataModelTab(string diagramName)
    {
        var tab = _tabs.FirstOrDefault(t => t.Kind == TabKind.DataModel
            && t.RouteKeyspace == ActiveTab?.RouteKeyspace && t.RouteKey == ActiveTab?.RouteKey
            && string.Equals(t.State.GetValueOrDefault("InitialDiagramName") as string, diagramName, StringComparison.Ordinal))
            ?? new TabDescriptor($"model:{Guid.NewGuid():N}", $"Model: {diagramName}", "bi-diagram-3", TabKind.DataModel);
        tab.State["InitialDiagramName"] = diagramName;
        OpenTab(tab);
        return tab;
    }

    public void ActivateTab(string tabId)
    {
        var tab = _tabs.FirstOrDefault(t => t.Id == tabId);
        if (tab is null) return;
        ActiveTab = tab;
        StateChanged?.Invoke();
    }

    public void CloseTab(string tabId)
    {
        var tab = _tabs.FirstOrDefault(t => t.Id == tabId);
        if (tab is null || !tab.Closable) return;

        int index = _tabs.IndexOf(tab);
        _tabs.Remove(tab);

        // If we closed the active tab, activate an adjacent one
        if (ActiveTab?.Id == tabId)
        {
            if (_tabs.Count == 0)
            {
                ActiveTab = null;
            }
            else
            {
                int newIndex = Math.Min(index, _tabs.Count - 1);
                ActiveTab = _tabs[newIndex];
            }
        }

        StateChanged?.Invoke();
    }

    public TabDescriptor OpenTableTab(string tableName)
    {
        var tab = new TabDescriptor($"table:{tableName}", tableName, "bi-table", TabKind.TableData)
        {
            ObjectName = tableName
        };
        OpenTab(tab);
        return _tabs.First(t => t.Id == tab.Id);
    }

    public TabDescriptor OpenViewTab(string viewName)
    {
        var tab = new TabDescriptor($"view:{viewName}", viewName, "bi-eye", TabKind.ViewData)
        {
            ObjectName = viewName
        };
        OpenTab(tab);
        return _tabs.First(t => t.Id == tab.Id);
    }

    public TabDescriptor OpenCollectionTab(string collectionName)
    {
        var tab = new TabDescriptor($"collection:{collectionName}", collectionName, "bi-braces", TabKind.CollectionData)
        {
            ObjectName = collectionName
        };
        OpenTab(tab);
        return _tabs.First(t => t.Id == tab.Id);
    }

    public TabDescriptor OpenCallbacksTab(string? selectedCallbackName = null, string? selectedCallbackKind = null, int? selectedCallbackArity = null)
    {
        const string tabId = "callbacks:host";
        TabDescriptor? existing = _tabs.FirstOrDefault(t => t.Id == tabId);
        if (existing is not null)
        {
            ApplyCallbackSelection(existing, selectedCallbackName, selectedCallbackKind, selectedCallbackArity);
            ActivateTab(existing.Id);
            return existing;
        }

        var tab = new TabDescriptor(tabId, "Callbacks", "bi-plug", TabKind.HostCallbacks);
        ApplyCallbackSelection(tab, selectedCallbackName, selectedCallbackKind, selectedCallbackArity);
        OpenTab(tab);
        return _tabs.First(t => t.Id == tab.Id);
    }

    public TabDescriptor OpenCodeModulesTab()
    {
        const string tabId = "code-modules";
        TabDescriptor? existing = _tabs.FirstOrDefault(t => t.Id == tabId);
        if (existing is not null)
        {
            ActivateTab(existing.Id);
            return existing;
        }

        var tab = new TabDescriptor(tabId, "Code Modules", "bi-filetype-cs", TabKind.CodeModules);
        OpenTab(tab);
        return _tabs.First(t => t.Id == tab.Id);
    }

    public TabDescriptor OpenQueryTab(string? initialSql = null, TabDescriptor? source = null)
    {
        int num = Interlocked.Increment(ref _queryCounter);
        var tab = new TabDescriptor($"query:{num}", $"Query {num}", "bi-terminal", TabKind.Query)
        {
            SqlText = initialSql ?? string.Empty
        };
        if (source is not null) tab.CopyRouteContextFrom(source);
        OpenTabCore(tab, inheritRoute: source is null);
        return tab;
    }

    public TabDescriptor OpenQueryDesignerTab(QueryDesignerState designerState)
    {
        TabDescriptor tab = OpenQueryTab();
        tab.DesignerStateJson = JsonSerializer.Serialize(designerState);
        tab.State["QueryMode"] = "Designer";
        return tab;
    }

    public TabDescriptor OpenSystemCatalogTab(string catalogName, string sql)
    {
        var tab = new TabDescriptor($"system:{catalogName}", $"System: {catalogName}", "bi-hdd-stack", TabKind.Query)
        {
            SqlText = sql
        };

        OpenTab(tab);
        return _tabs.First(t => t.Id == tab.Id);
    }

    public TabDescriptor OpenProcedureTab(string procedureName)
    {
        var tab = new TabDescriptor($"procedure:{procedureName}", procedureName, "bi-gear-wide-connected", TabKind.Procedure)
        {
            ObjectName = procedureName
        };
        tab.State["IsNewProcedure"] = false;
        OpenTab(tab);
        return _tabs.First(t => t.Id == tab.Id);
    }

    public TabDescriptor OpenNewProcedureTab()
    {
        var tab = new TabDescriptor("procedure:new", "New Procedure", "bi-gear-wide-connected", TabKind.Procedure);
        tab.State["IsNewProcedure"] = true;
        OpenTab(tab);
        return _tabs.First(t => t.Id == tab.Id);
    }

    public TabDescriptor OpenStorageTab()
    {
        var tab = new TabDescriptor("storage:inspect", "Storage", "bi-hdd-stack", TabKind.Storage);
        OpenTab(tab);
        return _tabs.First(t => t.Id == tab.Id);
    }

    public TabDescriptor OpenObservabilityTab()
    {
        const string tabId = "observability:runtime";
        TabDescriptor? existing = _tabs.FirstOrDefault(t => t.Id == tabId);
        if (existing is not null)
        {
            ActivateTab(existing.Id);
            return existing;
        }

        var tab = new TabDescriptor(
            tabId,
            "Observability",
            "bi-activity",
            TabKind.Observability);
        OpenTab(tab);
        return _tabs.First(t => t.Id == tab.Id);
    }

    public TabDescriptor OpenShardingTab()
    {
        const string tabId = "sharding:admin";
        TabDescriptor? existing = _tabs.FirstOrDefault(t => t.Id == tabId);
        if (existing is not null)
        {
            ActivateTab(existing.Id);
            return existing;
        }

        var tab = new TabDescriptor(tabId, "Sharding", "bi-hdd-network", TabKind.Sharding);
        OpenTab(tab);
        return _tabs.First(t => t.Id == tab.Id);
    }

    public TabDescriptor OpenPipelineTab()
    {
        int num = Interlocked.Increment(ref _queryCounter);
        var tab = new TabDescriptor($"pipeline:{num}", $"Pipeline {num}", "bi-diagram-3", TabKind.Pipeline);
        OpenTab(tab);
        return tab;
    }

    public TabDescriptor OpenTableDesignerTab()
    {
        int num = Interlocked.Increment(ref _queryCounter);
        var tab = new TabDescriptor($"designer:{num}", "New Table", "bi-table", TabKind.TableDesigner);
        OpenTab(tab);
        return tab;
    }

    public TabDescriptor OpenImportExportTab(string? tableName = null)
    {
        string tabId = string.IsNullOrWhiteSpace(tableName)
            ? "import-export"
            : $"import-export:{tableName}";
        var tab = new TabDescriptor(tabId, "Import / Export", "bi-arrow-left-right", TabKind.ImportExport)
        {
            InitialTableName = string.IsNullOrWhiteSpace(tableName) ? null : tableName,
        };
        OpenTab(tab);
        return _tabs.First(t => t.Id == tab.Id);
    }

    public TabDescriptor OpenDataModelTab(string? sourceName = null)
    {
        string tabId = string.IsNullOrWhiteSpace(sourceName)
            ? "data-model"
            : $"data-model:{sourceName}";
        var tab = new TabDescriptor(tabId, "Data Model", "bi-diagram-3", TabKind.DataModel)
        {
            InitialDataModelSourceName = string.IsNullOrWhiteSpace(sourceName) ? null : sourceName,
        };
        OpenTab(tab);
        return _tabs.First(t => t.Id == tab.Id);
    }

    public TabDescriptor OpenDataHygieneTab(DataHygieneSeed? seed = null)
    {
        const string tabId = "data-hygiene";
        TabDescriptor? existing = _tabs.FirstOrDefault(t => t.Id == tabId);
        if (existing is not null)
        {
            ApplyDataHygieneSeed(existing, seed);
            ApplyInheritedRouteContext(existing);
            ActivateTab(existing.Id);
            return existing;
        }

        var tab = new TabDescriptor(tabId, "Data Hygiene", "bi-shield-check", TabKind.DataHygiene);
        ApplyDataHygieneSeed(tab, seed);
        OpenTab(tab);
        return _tabs.First(t => t.Id == tab.Id);
    }

    public TabDescriptor OpenCompareDeployTab(CompareDeploySeed? seed = null)
    {
        const string tabId = "compare-deploy";
        TabDescriptor? existing = _tabs.FirstOrDefault(t => t.Id == tabId);
        if (existing is not null)
        {
            ApplyCompareDeploySeed(existing, seed);
            ActivateTab(existing.Id);
            return existing;
        }

        var tab = new TabDescriptor(tabId, "Compare / Deploy", "bi-file-earmark-diff", TabKind.CompareDeploy);
        ApplyCompareDeploySeed(tab, seed);
        OpenTab(tab);
        return _tabs.First(t => t.Id == tab.Id);
    }

    public TabDescriptor OpenTableScriptTab(string tableName)
        => OpenCompareDeployTab(CompareDeploySeed.ForTableScript(tableName));

    public TabDescriptor OpenFormDesignerTab(string? formId = null, string? initialTableName = null, string? title = null)
    {
        TabDescriptor tab;
        if (!string.IsNullOrWhiteSpace(formId))
        {
            tab = new TabDescriptor($"form-designer:{formId}", title ?? "Form Designer", "bi-ui-checks-grid", TabKind.FormDesigner)
            {
                FormId = formId,
            };
        }
        else
        {
            int num = Interlocked.Increment(ref _formDesignerCounter);
            tab = new TabDescriptor($"form-designer:new:{num}", title ?? "New Form", "bi-ui-checks-grid", TabKind.FormDesigner)
            {
                InitialTableName = initialTableName,
            };
        }

        if (!string.IsNullOrWhiteSpace(initialTableName))
            tab.InitialTableName = initialTableName;

        OpenTab(tab);
        return _tabs.First(t => t.Id == tab.Id);
    }

    public TabDescriptor OpenFormEntryTab(
        string formId,
        string? title = null,
        object? initialRecordId = null,
        string? initialMode = null,
        string? initialFilterExpression = null,
        IReadOnlyDictionary<string, object?>? initialFilterParameters = null)
    {
        string tabId = $"form-entry:{formId}";
        TabDescriptor? existing = _tabs.FirstOrDefault(t => t.Id == tabId);
        if (existing is not null)
        {
            ApplyFormEntryInitialState(existing, initialRecordId, initialMode, initialFilterExpression, initialFilterParameters);
            ApplyInheritedRouteContext(existing);
            ActivateTab(existing.Id);
            return existing;
        }

        var tab = new TabDescriptor(tabId, title ?? "Form Entry", "bi-file-earmark-text", TabKind.FormEntry)
        {
            FormId = formId,
        };
        ApplyFormEntryInitialState(tab, initialRecordId, initialMode, initialFilterExpression, initialFilterParameters);

        OpenTab(tab);
        return _tabs.First(t => t.Id == tab.Id);
    }

    private static void ApplyFormEntryInitialState(
        TabDescriptor tab,
        object? initialRecordId,
        string? initialMode,
        string? initialFilterExpression,
        IReadOnlyDictionary<string, object?>? initialFilterParameters)
    {
        tab.InitialRecordId = initialRecordId;
        tab.InitialFormEntryMode = string.IsNullOrWhiteSpace(initialMode) ? null : initialMode.Trim();
        tab.InitialFilterExpression = string.IsNullOrWhiteSpace(initialFilterExpression) ? null : initialFilterExpression.Trim();
        tab.InitialFilterParameters = initialFilterParameters;
    }

    private static void ApplyCallbackSelection(
        TabDescriptor tab,
        string? selectedCallbackName,
        string? selectedCallbackKind,
        int? selectedCallbackArity)
    {
        if (string.IsNullOrWhiteSpace(selectedCallbackName))
            return;

        tab.State["SelectedCallbackName"] = selectedCallbackName.Trim();
        tab.State["SelectedCallbackKind"] = string.IsNullOrWhiteSpace(selectedCallbackKind) ? null : selectedCallbackKind.Trim();
        tab.State["SelectedCallbackArity"] = selectedCallbackArity;
    }

    private static void ApplyDataHygieneSeed(TabDescriptor tab, DataHygieneSeed? seed)
    {
        if (seed is null)
            return;

        tab.InitialDataHygieneSeed = seed;
        tab.DataHygieneSeedVersion++;
    }

    private static void ApplyCompareDeploySeed(TabDescriptor tab, CompareDeploySeed? seed)
    {
        if (seed is null)
            return;

        tab.InitialCompareDeploySeed = seed;
        tab.CompareDeploySeedVersion++;
    }

    /// <summary>Open a table tab and switch it to Schema view.</summary>
    public TabDescriptor OpenTableSchemaTab(string tableName)
    {
        var tab = OpenTableTab(tableName);
        tab.State["ShowSchema"] = true;
        return tab;
    }

    /// <summary>Close any tabs referencing a specific object (e.g. after dropping a table).</summary>
    public void CloseTabsForObject(string objectName)
    {
        var toClose = _tabs.Where(t => t.ObjectName == objectName).ToList();
        foreach (var tab in toClose)
            CloseTab(tab.Id);
    }

    public void CloseTabsForForm(string formId)
    {
        var toClose = _tabs.Where(t => string.Equals(t.FormId, formId, StringComparison.Ordinal)).ToList();
        foreach (var tab in toClose)
            CloseTab(tab.Id);
    }

    public TabDescriptor OpenReportDesignerTab(string? reportId = null, string? sourceKind = null, string? sourceName = null, string? title = null)
    {
        TabDescriptor tab;
        if (!string.IsNullOrWhiteSpace(reportId))
        {
            tab = new TabDescriptor($"report-designer:{reportId}", title ?? "Report Designer", "bi-file-earmark-richtext", TabKind.ReportDesigner)
            {
                ReportId = reportId,
            };
        }
        else
        {
            int num = Interlocked.Increment(ref _reportDesignerCounter);
            tab = new TabDescriptor($"report-designer:new:{num}", title ?? "New Report", "bi-file-earmark-richtext", TabKind.ReportDesigner)
            {
                InitialReportSourceKind = sourceKind,
                InitialReportSourceName = sourceName,
            };
        }

        if (!string.IsNullOrWhiteSpace(sourceKind))
            tab.InitialReportSourceKind = sourceKind;
        if (!string.IsNullOrWhiteSpace(sourceName))
            tab.InitialReportSourceName = sourceName;

        OpenTab(tab);
        return _tabs.First(t => t.Id == tab.Id);
    }

    public TabDescriptor OpenReportPreviewTab(string reportId, string? title = null)
    {
        var tab = new TabDescriptor($"report-preview:{reportId}", title ?? "Report Preview", "bi-printer", TabKind.ReportPreview)
        {
            ReportId = reportId,
        };

        OpenTab(tab);
        return _tabs.First(t => t.Id == tab.Id);
    }

    public void CloseTabsForReport(string reportId)
    {
        var toClose = _tabs.Where(t => string.Equals(t.ReportId, reportId, StringComparison.Ordinal)).ToList();
        foreach (var tab in toClose)
            CloseTab(tab.Id);
    }
}
