using System.Text.Json.Nodes;
using System.Text.Json;
using Loom;

namespace Loom;

internal sealed record WorkflowRegistration(WorkflowDefinition Definition);

internal sealed class WorkflowRegistry : IWorkflowRegistry
{
    private readonly Lock _gate = new();
    private readonly Dictionary<(string, int), (WorkflowDefinition Def, string Json)> _defs = [];

    public WorkflowRegistry(IEnumerable<WorkflowRegistration> registrations)
    {
        foreach (var r in registrations) Register(r.Definition);
    }

    public void Register(WorkflowDefinition definition)
    {
        var errors = WorkflowValidator.Validate(definition);
        if (errors.Count > 0) throw new WorkflowValidationException(errors);
        var json = definition.ToJson();
        lock (_gate)
        {
            if (_defs.TryGetValue((definition.Name, definition.Version), out var existing))
            {
                if (existing.Json != json) throw new WorkflowValidationException([$"'{definition.Name}' version {definition.Version} is already registered with different content; publish a new version instead."]);
                return;
            }
            _defs[(definition.Name, definition.Version)] = (definition, json);
        }
    }

    public WorkflowDefinition Get(string name, int? version = null) => TryGet(name, version) ?? throw new UnknownWorkflowException(name, version);

    public WorkflowDefinition? TryGet(string name, int? version = null)
    {
        lock (_gate)
        {
            if (version is { } v) return _defs.TryGetValue((name, v), out var e) ? e.Def : null;
            return _defs.Where(k => k.Key.Item1 == name).OrderByDescending(k => k.Key.Item2).Select(k => k.Value.Def).FirstOrDefault();
        }
    }

    public IReadOnlyList<WorkflowDefinition> List() { lock (_gate) return _defs.Values.Select(v => v.Def).OrderBy(d => d.Name, StringComparer.Ordinal).ThenBy(d => d.Version).ToList(); }

    public IReadOnlyList<WorkflowDefinition> Latest() { lock (_gate) return _defs.Values.Select(v => v.Def).GroupBy(d => d.Name).Select(g => g.OrderByDescending(d => d.Version).First()).OrderBy(d => d.Name, StringComparer.Ordinal).ToList(); }
}

internal sealed class ActionRegistry(IEnumerable<IWorkflowAction> actions)
{
    private readonly Dictionary<string, IWorkflowAction> _actions = actions.ToDictionary(a => a.Name, StringComparer.Ordinal);
    public IWorkflowAction? Find(string name) => _actions.GetValueOrDefault(name);
}

internal sealed class DelegateAction(string name, Func<ActionContext, CancellationToken, Task<JsonNode?>> body) : IWorkflowAction
{
    public string Name => name;
    public Task<JsonNode?> ExecuteAsync(ActionContext context, CancellationToken cancellationToken) => body(context, cancellationToken);
}
