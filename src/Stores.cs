using Bedrock;

namespace Loom;

/// <summary>Single-process store for tests and small deployments. Tenant-isolated like the database store; nothing survives a restart.</summary>
public sealed class InMemoryWorkflowStore(ITenantContext tenant) : IWorkflowStore
{
    private readonly Lock _gate = new();
    private readonly Dictionary<Guid, WorkflowRun> _runs = [];

    private bool Visible(WorkflowRun r) => tenant.IsSystem || r.TenantId == tenant.TenantId;

    public Task<WorkflowRun?> FindByKeyAsync(string key, CancellationToken ct)
    {
        lock (_gate) return Task.FromResult(_runs.Values.FirstOrDefault(r => Visible(r) && r.IdempotencyKey == key)?.Clone());
    }

    public Task AddAsync(WorkflowRun run, CancellationToken ct)
    {
        lock (_gate)
        {
            if (run.IdempotencyKey is not null && _runs.Values.Any(r => r.TenantId == run.TenantId && r.IdempotencyKey == run.IdempotencyKey))
                throw new WorkflowConflictException($"Idempotency key '{run.IdempotencyKey}' is already used.");
            _runs[run.Id] = run.Clone();
        }
        return Task.CompletedTask;
    }

    public Task SaveAsync(WorkflowRun run, CancellationToken ct)
    {
        lock (_gate)
        {
            if (!_runs.TryGetValue(run.Id, out var stored) || !Visible(stored)) throw new RunNotFoundException(run.Id);
            if (stored.Rev != run.Rev) throw new WorkflowConflictException($"Run {run.Id} was modified concurrently.");
            run.Rev++;
            _runs[run.Id] = run.Clone();
        }
        return Task.CompletedTask;
    }

    public Task<WorkflowRun?> GetAsync(Guid id, CancellationToken ct)
    {
        lock (_gate) return Task.FromResult(_runs.TryGetValue(id, out var r) && Visible(r) ? r.Clone() : null);
    }

    public Task<IReadOnlyList<WorkflowRun>> ListAsync(string? workflow, WorkflowStatus? status, int take, CancellationToken ct)
    {
        lock (_gate)
            return Task.FromResult<IReadOnlyList<WorkflowRun>>(_runs.Values.Where(r => Visible(r) && (workflow is null || r.Workflow == workflow) && (status is null || r.Status == status))
                .OrderByDescending(r => r.StartedAt).Take(take).Select(r => r.Clone()).ToList());
    }

    public Task<IReadOnlyList<WorkflowRun>> ListDueAsync(DateTimeOffset now, int take, CancellationToken ct)
    {
        lock (_gate)
            return Task.FromResult<IReadOnlyList<WorkflowRun>>(_runs.Values.Where(r => r.Status == WorkflowStatus.Waiting && r.WakeAt <= now)
                .OrderBy(r => r.WakeAt).Take(take).Select(r => r.Clone()).ToList());
    }

    public Task<IReadOnlyList<WorkflowRun>> ListStalledAsync(DateTimeOffset updatedBefore, CancellationToken ct)
    {
        lock (_gate)
            return Task.FromResult<IReadOnlyList<WorkflowRun>>(_runs.Values.Where(r => r.Status == WorkflowStatus.Running && r.UpdatedAt < updatedBefore).Select(r => r.Clone()).ToList());
    }
}
