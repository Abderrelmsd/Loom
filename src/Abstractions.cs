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

/// <summary>
/// Supplies workflow definitions the registry does not hold, such as ones users author at run time and store per tenant. Consulted, in the
/// ambient tenant, when the registry has no such name (or version). A definition returned here is validated and must be immutable per version.
/// </summary>
public interface IWorkflowDefinitionSource
{
    /// <summary>The definition, or null when this source does not know it. <paramref name="version"/> null means the latest.</summary>
    ValueTask<WorkflowDefinition?> FindAsync(string name, int? version, CancellationToken cancellationToken);
}

/// <summary>
/// Optional: wakes waiting runs at the right moment (a durable scheduled message, say). Without one, waiting runs are woken by
/// <see cref="IWorkflowEngine.WakeDueAsync"/> sweeps (the recovery job also runs one).
/// </summary>
public interface IWorkflowWakeScheduler
{
    /// <summary>Asks for <see cref="IWorkflowEngine.WakeAsync"/> on the run at (or after) <paramref name="wakeAt"/>, in its tenant.</summary>
    Task ScheduleAsync(Guid runId, string tenantId, DateTimeOffset wakeAt, CancellationToken cancellationToken);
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

    /// <summary>
    /// Continues a <see cref="WorkflowStatus.Waiting"/> run whose wait is over (a run not yet due, or not waiting, is returned unchanged,
    /// so an early or repeated wake-up is harmless).
    /// </summary>
    Task<WorkflowRun> WakeAsync(Guid runId, CancellationToken cancellationToken = default);

    /// <summary>Cross-tenant sweep: wakes up to <paramref name="max"/> waiting runs that are due. Returns how many were woken.</summary>
    Task<int> WakeDueAsync(int max = 500, CancellationToken cancellationToken = default);

    /// <summary>
    /// Moves an unfinished run onto another version of its workflow, at the step with the same id (or <paramref name="atStep"/>).
    /// Throws <see cref="InvalidRunStateException"/> when that step does not exist in the target version.
    /// </summary>
    Task<WorkflowRun> MigrateAsync(Guid runId, int toVersion, string? atStep = null, CancellationToken cancellationToken = default);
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
    /// <summary>Cross-tenant: up to <paramref name="take"/> Waiting runs with <see cref="WorkflowRun.WakeAt"/> at or before <paramref name="now"/>, earliest first.</summary>
    Task<IReadOnlyList<WorkflowRun>> ListDueAsync(DateTimeOffset now, int take, CancellationToken ct);
}
