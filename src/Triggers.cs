using System.Text.Json.Nodes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Bedrock;
using Mesh;

namespace Loom;

/// <summary>Subscribes the latest version of each workflow to its Mesh event triggers, and validates the registry at startup.</summary>
internal sealed class TriggerHost(IWorkflowRegistry registry, IServiceProvider sp, ITenantContextAccessor tenants, ILogger<TriggerHost> logger) : IHostedService
{
    private List<IDisposable> _subs = [];

    public Task StartAsync(CancellationToken cancellationToken)
    {
        var eventTriggers = registry.Latest().SelectMany(d => d.Triggers.Where(t => t.Kind == TriggerKind.Event).Select(t => (Def: d, Trigger: t))).ToList();
        if (eventTriggers.Count == 0) return Task.CompletedTask;

        var bus = sp.GetService<IEventBus>() ?? throw new InvalidOperationException("Workflows have event triggers but no IEventBus is registered; call AddMesh().");
        foreach (var name in eventTriggers.Select(t => t.Trigger.EventName!).Distinct())
        {
            var mine = eventTriggers.Where(t => t.Trigger.EventName == name).ToList();
            _subs.Add(bus.SubscribeRaw(name, (env, ct) => OnEventAsync(env, mine, ct)));
        }
        return Task.CompletedTask;
    }

    private async Task OnEventAsync(EventEnvelope env, List<(WorkflowDefinition Def, TriggerDefinition Trigger)> triggers, CancellationToken ct)
    {
        if (env.TenantId is null) { logger.LogWarning("Event {Event} ({Id}) has no tenant; workflow triggers ignore it", env.EventName, env.Id); return; }
        JsonNode? payload = null;
        try { payload = JsonNode.Parse(env.Payload); } catch (System.Text.Json.JsonException) { /* non-JSON payload: the run gets no input */ }

        using var _ = tenants.Use(env.TenantId);
        var engine = sp.GetRequiredService<IWorkflowEngine>();
        foreach (var (def, trigger) in triggers)
        {
            if (trigger.Filter is not null && !Conditions.Evaluate(trigger.Filter, payload)) continue;
            try { await engine.StartAsync(def.Name, payload, new StartOptions { Version = def.Version, IdempotencyKey = $"event:{env.Id}:{def.Name}" }, ct); }
            catch (Exception ex) when (ex is not OperationCanceledException) { logger.LogError(ex, "Starting {Workflow} from event {Event} ({Id}) failed", def.Name, env.EventName, env.Id); }
        }
    }

    public Task StopAsync(CancellationToken cancellationToken)
    {
        // A host can be stopped twice at once (its own stop and its disposal): whoever takes the list releases it.
        foreach (var s in Interlocked.Exchange(ref _subs, [])) s.Dispose();
        return Task.CompletedTask;
    }
}
