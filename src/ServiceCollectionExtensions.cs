using System.Text.Json.Nodes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;
using Bedrock;
using Loom.Data;
using Metronome;

namespace Loom;

public static class ServiceCollectionExtensions
{
    /// <summary>
    /// Registers the workflow engine. Requires Bedrock (tenant context) and Mesh (for event triggers and lifecycle events). Storage defaults to in-memory —
    /// call <see cref="AddLoomBedrockData"/> for durable runs. Schedule triggers and stalled-run recovery need Metronome (<c>AddMetronome</c>).
    /// </summary>
    public static IServiceCollection AddLoom(this IServiceCollection services, Action<LoomOptions>? configure = null)
    {
        var o = services.AddOptions<LoomOptions>();
        if (configure is not null) o.Configure(configure);
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IValidateOptions<LoomOptions>, LoomOptionsValidator>());
        services.AddOptionsWithValidateOnStart<LoomOptions>();

        services.TryAddSingleton(TimeProvider.System);
        services.TryAddSingleton<IWorkflowStore, InMemoryWorkflowStore>();
        services.TryAddSingleton<IWorkflowRegistry, WorkflowRegistry>();
        services.TryAddSingleton<ActionRegistry>();
        services.TryAddSingleton<IWorkflowEngine, WorkflowEngine>();
        services.AddHostedService<TriggerHost>();
        return services;
    }

    /// <summary>Durable run state on Bedrock (<c>loom_runs</c>, RLS-protected).</summary>
    public static IServiceCollection AddLoomBedrockData(this IServiceCollection services)
    {
        services.AddBedrockDbContext<LoomDb>();
        services.TryAddSingleton<ILoomDbFactory, BedrockLoomDbFactory>();
        services.RemoveAll<IWorkflowStore>();
        services.AddSingleton<IWorkflowStore, EfWorkflowStore>();
        return services;
    }

    /// <summary>Registers a workflow version and, for each schedule trigger, the Metronome job that starts it.</summary>
    public static IServiceCollection AddWorkflow(this IServiceCollection services, WorkflowDefinition definition)
    {
        var errors = WorkflowValidator.Validate(definition);
        if (errors.Count > 0) throw new WorkflowValidationException(errors);
        services.AddSingleton(new WorkflowRegistration(definition));

        var i = 0;
        foreach (var trigger in definition.Triggers.Where(t => t.Kind == TriggerKind.Schedule))
        {
            var (name, tenantId, version) = ($"loom:{definition.Name}:v{definition.Version}:{i++}", trigger.TenantId!, definition.Version);
            var tz = trigger.TimeZoneId is null ? null : TimeZoneInfo.FindSystemTimeZoneById(trigger.TimeZoneId);
            services.AddScheduledJob(name, trigger.Cron!, async (ctx, ct) =>
            {
                var registry = ctx.Services.GetRequiredService<IWorkflowRegistry>();
                if (registry.TryGet(definition.Name)?.Version != version) return;                  // only the latest version's schedule is live
                using var _ = ctx.Services.GetRequiredService<ITenantContextAccessor>().Use(tenantId);
                await ctx.Services.GetRequiredService<IWorkflowEngine>().StartAsync(definition.Name, new JsonObject { ["scheduledFor"] = ctx.ScheduledFor },
                    new StartOptions { Version = version, IdempotencyKey = $"schedule:{name}:{ctx.ScheduledFor:O}" }, ct);
            }, o => o.TimeZone = tz);
        }
        return services;
    }

    /// <summary>Registers the job that continues orphaned runs (see <see cref="IWorkflowEngine.ResumeStalledAsync"/>) and wakes waits that are due. Requires Metronome.</summary>
    public static IServiceCollection AddLoomRecoveryJob(this IServiceCollection services)
        => services.AddScheduledJob("loom:recover-stalled-runs", "*/5 * * * *", async (ctx, ct) =>
        {
            var o = ctx.Services.GetRequiredService<IOptions<LoomOptions>>().Value;
            var engine = ctx.Services.GetRequiredService<IWorkflowEngine>();
            await engine.ResumeStalledAsync(o.StalledAfter, ct);
            await engine.WakeDueAsync(cancellationToken: ct);                                    // waits whose scheduled wake-up was lost
        });

    /// <summary>Adds a source of definitions the registry does not hold (authored at run time, stored per tenant).</summary>
    public static IServiceCollection AddWorkflowDefinitionSource<T>(this IServiceCollection services) where T : class, IWorkflowDefinitionSource
        => services.AddSingleton<IWorkflowDefinitionSource, T>();

    public static IServiceCollection AddWorkflowAction<T>(this IServiceCollection services) where T : class, IWorkflowAction
        => services.AddSingleton<IWorkflowAction, T>();

    public static IServiceCollection AddWorkflowAction(this IServiceCollection services, string name, Func<ActionContext, CancellationToken, Task<JsonNode?>> body)
        => services.AddSingleton<IWorkflowAction>(new DelegateAction(name, body));
}
