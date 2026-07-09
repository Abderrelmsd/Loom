using System.Text.Json.Nodes;

namespace Loom;

/// <summary>Everything an action needs for one attempt of one step.</summary>
/// <param name="StepIdempotencyKey"><c>{runId}:{stepId}</c> — stable across attempts and crash-recovery re-executions, so external side effects can be de-duplicated.</param>
/// <param name="Parameters">The step parameters with <c>{{path}}</c> references already resolved against the run data.</param>
/// <param name="Data">A snapshot of the run data (<c>input</c>, earlier step outputs…).</param>
public sealed record ActionContext(Guid RunId, string Workflow, int WorkflowVersion, string StepId, int Attempt, string StepIdempotencyKey,
    string TenantId, JsonObject Parameters, JsonObject Data, IServiceProvider Services);

/// <summary>A unit of work a workflow step can call. Register with <c>AddWorkflowAction</c>. The returned node is stored as <c>steps.{id}.output</c>.</summary>
public interface IWorkflowAction
{
    string Name { get; }
    Task<JsonNode?> ExecuteAsync(ActionContext context, CancellationToken cancellationToken);
}

public interface IWorkflowRegistry
{
    /// <summary>Registers a version. Re-registering identical content is a no-op; different content under the same name+version throws.</summary>
    void Register(WorkflowDefinition definition);
    WorkflowDefinition Get(string name, int? version = null);
    WorkflowDefinition? TryGet(string name, int? version = null);
    IReadOnlyList<WorkflowDefinition> List();
    /// <summary>The highest version of each workflow (the ones whose triggers are live).</summary>
    IReadOnlyList<WorkflowDefinition> Latest();
}

public sealed class StartOptions
{
    /// <summary>Default: the latest registered version.</summary>
    public int? Version { get; init; }
    /// <summary>Starting twice with the same key in one tenant yields the same run (event redelivery, retried API calls).</summary>
    public string? IdempotencyKey { get; init; }
}

public interface IWorkflowEngine
{
    /// <summary>Starts a run in the current tenant and drives it until it finishes or reaches an approval.</summary>
    Task<WorkflowRun> StartAsync(string workflow, System.Text.Json.Nodes.JsonNode? input = null, StartOptions? options = null, CancellationToken cancellationToken = default);

    /// <summary>Supplies the decision for a run waiting on approval and continues it. No polling: the run sleeps in storage until this call.</summary>
    Task<WorkflowRun> ResumeAsync(Guid runId, ApprovalDecision decision, CancellationToken cancellationToken = default);

    Task<WorkflowRun> CancelAsync(Guid runId, CancellationToken cancellationToken = default);
    Task<WorkflowRun> GetAsync(Guid runId, CancellationToken cancellationToken = default);
    Task<IReadOnlyList<WorkflowRun>> ListAsync(string? workflow = null, WorkflowStatus? status = null, int take = 50, CancellationToken cancellationToken = default);

    /// <summary>Continues runs stuck in <see cref="WorkflowStatus.Running"/> because their instance died. A step in flight may execute again (at-least-once) — use <see cref="ActionContext.StepIdempotencyKey"/>.</summary>
    Task<int> ResumeStalledAsync(TimeSpan olderThan, CancellationToken cancellationToken = default);
}

/// <summary>Run persistence. Everything is tenant-scoped except <see cref="ListStalledAsync"/>.</summary>
public interface IWorkflowStore
{
    Task<WorkflowRun?> FindByKeyAsync(string idempotencyKey, CancellationToken ct);
    /// <summary>Inserts a new run. Throws <see cref="WorkflowConflictException"/> if the idempotency key is already used.</summary>
    Task AddAsync(WorkflowRun run, CancellationToken ct);
    /// <summary>Saves iff the stored <see cref="WorkflowRun.Rev"/> equals <c>run.Rev</c>; increments it. Otherwise throws <see cref="WorkflowConflictException"/>.</summary>
    Task SaveAsync(WorkflowRun run, CancellationToken ct);
    Task<WorkflowRun?> GetAsync(Guid id, CancellationToken ct);
    Task<IReadOnlyList<WorkflowRun>> ListAsync(string? workflow, WorkflowStatus? status, int take, CancellationToken ct);
    /// <summary>Cross-tenant: Running runs not updated since <paramref name="updatedBefore"/>.</summary>
    Task<IReadOnlyList<WorkflowRun>> ListStalledAsync(DateTimeOffset updatedBefore, CancellationToken ct);
}
