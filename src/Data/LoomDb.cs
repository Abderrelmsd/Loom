using System.Text.Json;
using System.Text.Json.Nodes;
using Microsoft.EntityFrameworkCore;
using Bedrock;

namespace Loom.Data;

public class WorkflowRunRow : ITenantScoped
{
    public Guid Id { get; set; }
    public string TenantId { get; set; } = "";
    public string Workflow { get; set; } = "";
    public int WorkflowVersion { get; set; }
    public WorkflowStatus Status { get; set; }
    public string? CurrentStep { get; set; }
    public string DataJson { get; set; } = "{}";
    public string HistoryJson { get; set; } = "[]";
    public string? Error { get; set; }
    public string? IdempotencyKey { get; set; }
    public DateTimeOffset StartedAt { get; set; }
    public DateTimeOffset UpdatedAt { get; set; }
    public DateTimeOffset? FinishedAt { get; set; }
    public long Rev { get; set; }
    public DateTimeOffset? WakeAt { get; set; }
}

public sealed class LoomDb(DbContextOptions<LoomDb> options, ITenantContext tenant) : BedrockDbContext(options, tenant)
{
    public DbSet<WorkflowRunRow> Runs => Set<WorkflowRunRow>();

    protected override void OnModelCreating(ModelBuilder mb)
    {
        mb.Entity<WorkflowRunRow>(e =>
        {
            e.ToTable("loom_runs"); e.HasKey(x => x.Id);
            e.Property(x => x.Workflow).HasMaxLength(60); e.Property(x => x.CurrentStep).HasMaxLength(200); e.Property(x => x.IdempotencyKey).HasMaxLength(300);
            e.Property(x => x.Status).HasConversion<int>();
            e.Property(x => x.Rev).IsConcurrencyToken();
            e.HasIndex(x => new { x.TenantId, x.Workflow, x.StartedAt });
            e.HasIndex(x => new { x.Status, x.UpdatedAt });
            e.HasIndex(x => new { x.Status, x.WakeAt });
            e.HasIndex(x => new { x.TenantId, x.IdempotencyKey }).IsUnique().HasFilter("\"IdempotencyKey\" IS NOT NULL");
        });
        base.OnModelCreating(mb);
    }

    public string GenerateSchemaScript() => this.GenerateScript();
}

public interface ILoomDbFactory
{
    LoomDb CreateTenant();
    /// <summary>Cross-tenant, for the stalled-run sweep only.</summary>
    LoomDb CreateSystem();
}

internal sealed class BedrockLoomDbFactory(IBedrockDbContextFactory<LoomDb> inner, ITenantContextAccessor tenants) : ILoomDbFactory
{
    public LoomDb CreateTenant() => inner.CreateTenant();

    public LoomDb CreateSystem()
    {
        using var _ = tenants.UseSystem();
        return inner.CreateSystem();
    }
}

/// <summary>Runs persisted on Bedrock: tenant-scoped rows under RLS, optimistic concurrency on <c>Rev</c>.</summary>
public sealed class EfWorkflowStore(ILoomDbFactory dbs) : IWorkflowStore
{
    public async Task<WorkflowRun?> FindByKeyAsync(string key, CancellationToken ct)
    {
        await using var db = dbs.CreateTenant();
        var row = await db.Runs.AsNoTracking().FirstOrDefaultAsync(r => r.IdempotencyKey == key, ct);
        return row is null ? null : ToRun(row);
    }

    public async Task AddAsync(WorkflowRun run, CancellationToken ct)
    {
        await using var db = dbs.CreateTenant();
        if (run.IdempotencyKey is not null && await db.Runs.AnyAsync(r => r.IdempotencyKey == run.IdempotencyKey, ct))
            throw new WorkflowConflictException($"Idempotency key '{run.IdempotencyKey}' is already used.");
        var row = new WorkflowRunRow(); Fill(row, run);
        db.Runs.Add(row);
        try { await db.SaveChangesAsync(ct); }
        catch (DbUpdateException ex) when (run.IdempotencyKey is not null) { throw new WorkflowConflictException($"Idempotency key '{run.IdempotencyKey}' is already used. ({ex.GetType().Name})"); }
    }

    public async Task SaveAsync(WorkflowRun run, CancellationToken ct)
    {
        await using var db = dbs.CreateTenant();
        var row = await db.Runs.FirstOrDefaultAsync(r => r.Id == run.Id, ct) ?? throw new RunNotFoundException(run.Id);
        if (row.Rev != run.Rev) throw new WorkflowConflictException($"Run {run.Id} was modified concurrently.");
        Fill(row, run); row.Rev = run.Rev + 1;
        try { await db.SaveChangesAsync(ct); }
        catch (DbUpdateConcurrencyException) { throw new WorkflowConflictException($"Run {run.Id} was modified concurrently."); }
        run.Rev = row.Rev;
    }

    public async Task<WorkflowRun?> GetAsync(Guid id, CancellationToken ct)
    {
        await using var db = dbs.CreateTenant();
        var row = await db.Runs.AsNoTracking().FirstOrDefaultAsync(r => r.Id == id, ct);
        return row is null ? null : ToRun(row);
    }

    public async Task<IReadOnlyList<WorkflowRun>> ListAsync(string? workflow, WorkflowStatus? status, int take, CancellationToken ct)
    {
        await using var db = dbs.CreateTenant();
        var q = db.Runs.AsNoTracking();
        if (workflow is not null) q = q.Where(r => r.Workflow == workflow);
        if (status is not null) q = q.Where(r => r.Status == status);
        return (await q.OrderByDescending(r => r.StartedAt).Take(take).ToListAsync(ct)).Select(ToRun).ToList();
    }

    public async Task<IReadOnlyList<WorkflowRun>> ListDueAsync(DateTimeOffset now, int take, CancellationToken ct)
    {
        await using var db = dbs.CreateSystem();
        return (await db.Runs.AsNoTracking().Where(r => r.Status == WorkflowStatus.Waiting && r.WakeAt <= now).OrderBy(r => r.WakeAt).Take(take)
            .ToListAsync(ct)).Select(ToRun).ToList();
    }

    public async Task<IReadOnlyList<WorkflowRun>> ListStalledAsync(DateTimeOffset updatedBefore, CancellationToken ct)
    {
        await using var db = dbs.CreateSystem();
        return (await db.Runs.AsNoTracking().Where(r => r.Status == WorkflowStatus.Running && r.UpdatedAt < updatedBefore).ToListAsync(ct)).Select(ToRun).ToList();
    }

    private static void Fill(WorkflowRunRow row, WorkflowRun run)
    {
        row.Id = run.Id; row.Workflow = run.Workflow; row.WorkflowVersion = run.WorkflowVersion; row.Status = run.Status; row.CurrentStep = run.CurrentStep;
        row.DataJson = run.Data.ToJsonString(); row.HistoryJson = JsonSerializer.Serialize(run.History, WorkflowJson.Options);
        row.Error = run.Error; row.IdempotencyKey = run.IdempotencyKey; row.StartedAt = run.StartedAt; row.UpdatedAt = run.UpdatedAt; row.FinishedAt = run.FinishedAt;
        row.WakeAt = run.WakeAt;
        if (row.TenantId.Length == 0) row.TenantId = run.TenantId; // stamped again by the tenant interceptor on insert
    }

    private static WorkflowRun ToRun(WorkflowRunRow r) => new()
    {
        Id = r.Id, TenantId = r.TenantId, Workflow = r.Workflow, WorkflowVersion = r.WorkflowVersion, Status = r.Status, CurrentStep = r.CurrentStep,
        Data = (JsonObject)JsonNode.Parse(r.DataJson)!, History = JsonSerializer.Deserialize<List<StepRecord>>(r.HistoryJson, WorkflowJson.Options) ?? [],
        Error = r.Error, IdempotencyKey = r.IdempotencyKey, StartedAt = r.StartedAt, UpdatedAt = r.UpdatedAt, FinishedAt = r.FinishedAt, Rev = r.Rev, WakeAt = r.WakeAt,
    };
}
