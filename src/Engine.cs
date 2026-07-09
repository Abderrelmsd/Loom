using System.Text.Json.Nodes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Bedrock;
using Mesh;

namespace Loom;

public sealed class LoomOptions
{
    public const string SectionName = "Loom";
    /// <summary>Safety valve against loops in a step graph: a run that executes more steps than this fails.</summary>
    public int MaxStepExecutions { get; set; } = 1000;
    /// <summary>Default for action steps without their own <see cref="RetryPolicy"/>.</summary>
    public int DefaultMaxAttempts { get; set; } = 1;
    /// <summary>A run untouched this long while Running is considered orphaned by <see cref="IWorkflowEngine.ResumeStalledAsync"/> (the recovery job).</summary>
    public TimeSpan StalledAfter { get; set; } = TimeSpan.FromMinutes(10);
    /// <summary>Cron of the recovery job; empty disables it.</summary>
    public string RecoveryCron { get; set; } = "*/5 * * * *";
}

internal sealed class LoomOptionsValidator : IValidateOptions<LoomOptions>
{
    public ValidateOptionsResult Validate(string? name, LoomOptions o)
    {
        var errors = new List<string>();
        if (o.MaxStepExecutions < 1) errors.Add("MaxStepExecutions must be >= 1.");
        if (o.DefaultMaxAttempts is < 1 or > 20) errors.Add("DefaultMaxAttempts must be 1-20.");
        if (o.StalledAfter <= TimeSpan.Zero) errors.Add("StalledAfter must be positive.");
        return errors.Count == 0 ? ValidateOptionsResult.Success : ValidateOptionsResult.Fail(errors);
    }
}

internal sealed class WorkflowEngine(IWorkflowRegistry registry, IWorkflowStore store, ActionRegistry actions, IServiceScopeFactory scopes, ITenantContextAccessor tenants,
    IServiceProvider sp, IOptions<LoomOptions> options, TimeProvider time, ILogger<WorkflowEngine> logger) : IWorkflowEngine
{
    private readonly LoomOptions _o = options.Value;

    public async Task<WorkflowRun> StartAsync(string workflow, JsonNode? input = null, StartOptions? options = null, CancellationToken cancellationToken = default)
    {
        var def = registry.Get(workflow, options?.Version);
        var tenantId = tenants.RequireTenantId();

        if (options?.IdempotencyKey is { } key && await store.FindByKeyAsync(key, cancellationToken) is { } existing) return existing;

        var now = time.GetUtcNow();
        var run = new WorkflowRun
        {
            Id = Guid.NewGuid(), TenantId = tenantId, Workflow = def.Name, WorkflowVersion = def.Version, Status = WorkflowStatus.Running, CurrentStep = def.Start,
            Data = new JsonObject { ["input"] = input?.DeepClone() }, IdempotencyKey = options?.IdempotencyKey, StartedAt = now, UpdatedAt = now,
        };
        try { await store.AddAsync(run, cancellationToken); }
        catch (WorkflowConflictException) when (options?.IdempotencyKey is not null)
        {
            // lost a race on the idempotency key: hand back the winner's run
            return await store.FindByKeyAsync(options.IdempotencyKey, cancellationToken) ?? throw new WorkflowConflictException($"Idempotency key '{options.IdempotencyKey}' is already used.");
        }

        return await AdvanceAsync(run, def, cancellationToken);
    }

    public async Task<WorkflowRun> ResumeAsync(Guid runId, ApprovalDecision decision, CancellationToken cancellationToken = default)
    {
        var run = await store.GetAsync(runId, cancellationToken) ?? throw new RunNotFoundException(runId);
        if (run.Status != WorkflowStatus.WaitingApproval || run.CurrentStep is null)
            throw new InvalidRunStateException($"Run {runId} is {run.Status}, not waiting for approval.");

        var def = registry.Get(run.Workflow, run.WorkflowVersion);
        var step = def.Step(run.CurrentStep)!;
        var allowed = step.Approval?.Approvers ?? [];
        if (allowed.Count > 0 && (decision.DecidedBy is null || !allowed.Contains(decision.DecidedBy, StringComparer.Ordinal)))
            throw new ApprovalNotPermittedException(decision.DecidedBy ?? "(anonymous)");

        var now = time.GetUtcNow();
        var approvals = run.Data["approvals"] as JsonObject ?? (JsonObject)(run.Data["approvals"] = new JsonObject());
        approvals[step.Id] = new JsonObject { ["approved"] = decision.Approved, ["by"] = decision.DecidedBy, ["comment"] = decision.Comment, ["at"] = now };
        run.History.Add(new StepRecord(step.Id, StepKind.Approval, decision.Approved ? StepOutcome.Approved : StepOutcome.Rejected, 1, run.UpdatedAt, now, null, decision.DecidedBy));
        run.Status = WorkflowStatus.Running;

        var next = decision.Approved ? step.Next : step.OnReject;
        if (!decision.Approved && step.OnReject is null) { await FinishAsync(run, def, WorkflowStatus.Rejected, "Rejected at approval step '" + step.Id + "'.", cancellationToken); return run; }
        run.CurrentStep = next;
        await SaveAsync(run, cancellationToken);
        return await AdvanceAsync(run, def, cancellationToken);
    }

    public async Task<WorkflowRun> CancelAsync(Guid runId, CancellationToken cancellationToken = default)
    {
        var run = await store.GetAsync(runId, cancellationToken) ?? throw new RunNotFoundException(runId);
        if (run.IsFinished) throw new InvalidRunStateException($"Run {runId} already finished ({run.Status}).");
        await FinishAsync(run, registry.TryGet(run.Workflow, run.WorkflowVersion), WorkflowStatus.Cancelled, "Cancelled.", cancellationToken);
        return run;
    }

    public async Task<WorkflowRun> GetAsync(Guid runId, CancellationToken cancellationToken = default)
        => await store.GetAsync(runId, cancellationToken) ?? throw new RunNotFoundException(runId);

    public Task<IReadOnlyList<WorkflowRun>> ListAsync(string? workflow = null, WorkflowStatus? status = null, int take = 50, CancellationToken cancellationToken = default)
        => store.ListAsync(workflow, status, Math.Clamp(take, 1, 500), cancellationToken);

    public async Task<int> ResumeStalledAsync(TimeSpan olderThan, CancellationToken cancellationToken = default)
    {
        var stalled = await store.ListStalledAsync(time.GetUtcNow() - olderThan, cancellationToken);
        var resumed = 0;
        foreach (var candidate in stalled)
        {
            using var _ = tenants.Use(candidate.TenantId);
            try
            {
                var run = await store.GetAsync(candidate.Id, cancellationToken);
                if (run is null || run.Status != WorkflowStatus.Running) continue;
                var def = registry.TryGet(run.Workflow, run.WorkflowVersion);
                if (def is null) { logger.LogWarning("Cannot recover run {Run}: {Workflow} v{Version} is not registered", run.Id, run.Workflow, run.WorkflowVersion); continue; }
                run.UpdatedAt = time.GetUtcNow();
                await store.SaveAsync(run, cancellationToken);                 // claims it: a competing recovery gets a conflict
                await AdvanceAsync(run, def, cancellationToken);
                resumed++;
            }
            catch (WorkflowConflictException) { /* another instance took it */ }
            catch (Exception ex) when (ex is not OperationCanceledException) { logger.LogError(ex, "Recovery of run {Run} failed", candidate.Id); }
        }
        return resumed;
    }

    // ---- the step loop ------------------------------------------------------------------------------------

    private async Task<WorkflowRun> AdvanceAsync(WorkflowRun run, WorkflowDefinition def, CancellationToken ct)
    {
        var executed = 0;
        while (run.Status == WorkflowStatus.Running)
        {
            if (run.CurrentStep is not { } stepId) { await FinishAsync(run, def, WorkflowStatus.Succeeded, null, ct); break; }
            if (++executed > _o.MaxStepExecutions) { await FinishAsync(run, def, WorkflowStatus.Failed, $"Exceeded {_o.MaxStepExecutions} step executions (loop in the step graph?).", ct); break; }

            var step = def.Step(stepId) ?? throw new WorkflowException($"Run {run.Id} points at unknown step '{stepId}'.");
            var started = time.GetUtcNow();

            switch (step.Kind)
            {
                case StepKind.Condition:
                {
                    var result = Conditions.Evaluate(step.Condition!, run.Data);
                    run.History.Add(new StepRecord(step.Id, step.Kind, result ? StepOutcome.BranchedTrue : StepOutcome.BranchedFalse, 1, started, time.GetUtcNow()));
                    run.CurrentStep = result ? step.IfTrue : step.IfFalse;
                    await SaveAsync(run, ct);
                    break;
                }
                case StepKind.Approval:
                {
                    run.Status = WorkflowStatus.WaitingApproval;
                    run.History.Add(new StepRecord(step.Id, step.Kind, StepOutcome.Waiting, 1, started, started));
                    await SaveAsync(run, ct);
                    await PublishAsync(new ApprovalRequested(run.Id, run.Workflow, run.WorkflowVersion, step.Id, step.Approval!.Approvers, step.Approval.Description), run, ct);
                    return run;
                }
                default:
                    await RunActionAsync(run, def, step, started, ct);
                    break;
            }
        }
        return run;
    }

    private async Task RunActionAsync(WorkflowRun run, WorkflowDefinition def, StepDefinition step, DateTimeOffset started, CancellationToken ct)
    {
        var retry = step.Retry ?? new RetryPolicy { MaxAttempts = _o.DefaultMaxAttempts };
        var attempt = 0; string? error = null; JsonNode? output = null; var ok = false;

        while (true)
        {
            attempt++;
            try
            {
                var action = actions.Find(step.Action!) ?? throw new NonRetryableException($"No action named '{step.Action}' is registered.");
                await using var scope = scopes.CreateAsyncScope();
                var ctx = new ActionContext(run.Id, def.Name, def.Version, step.Id, attempt, $"{run.Id}:{step.Id}", run.TenantId,
                    Templating.Resolve(step.Parameters, run.Data), (JsonObject)run.Data.DeepClone(), scope.ServiceProvider);
                output = await action.ExecuteAsync(ctx, ct);
                ok = true; break;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested) { throw; }   // host shutting down: the run stays Running and is recovered later
            catch (Exception ex)
            {
                error = $"{ex.GetType().Name}: {ex.Message}";
                logger.LogWarning(ex, "Workflow {Workflow} run {Run} step {Step} attempt {Attempt} failed", def.Name, run.Id, step.Id, attempt);
                if (ex is NonRetryableException || attempt >= retry.MaxAttempts) break;
                await Task.Delay(retry.DelayFor(attempt), time, ct);
            }
        }

        var finished = time.GetUtcNow();
        var steps = run.Data["steps"] as JsonObject ?? (JsonObject)(run.Data["steps"] = new JsonObject());
        if (ok)
        {
            steps[step.Id] = new JsonObject { ["output"] = output, ["attempts"] = attempt };
            run.History.Add(new StepRecord(step.Id, step.Kind, StepOutcome.Succeeded, attempt, started, finished));
            run.CurrentStep = step.Next;
            await SaveAsync(run, ct);
            return;
        }

        run.History.Add(new StepRecord(step.Id, step.Kind, StepOutcome.Failed, attempt, started, finished, error));
        if (step.OnError is not null)
        {
            run.Data["error"] = new JsonObject { ["step"] = step.Id, ["message"] = error };
            run.CurrentStep = step.OnError;
            await SaveAsync(run, ct);
            return;
        }
        await FinishAsync(run, def, WorkflowStatus.Failed, $"Step '{step.Id}' failed after {attempt} attempt(s): {error}", ct);
    }

    private async Task SaveAsync(WorkflowRun run, CancellationToken ct)
    {
        run.UpdatedAt = time.GetUtcNow();
        await store.SaveAsync(run, ct);
    }

    private async Task FinishAsync(WorkflowRun run, WorkflowDefinition? def, WorkflowStatus status, string? error, CancellationToken ct)
    {
        run.Status = status; run.Error = error; run.CurrentStep = status == WorkflowStatus.Succeeded ? null : run.CurrentStep; run.FinishedAt = time.GetUtcNow();
        await SaveAsync(run, ct);
        await PublishAsync(new WorkflowRunFinished(run.Id, run.Workflow, run.WorkflowVersion, status, error), run, ct);
    }

    private async Task PublishAsync<T>(T evt, WorkflowRun run, CancellationToken ct) where T : notnull
    {
        if (sp.GetService<IEventBus>() is not { } bus) return;
        try { await bus.PublishAsync(evt, new PublishOptions { TenantId = run.TenantId, CorrelationId = run.Id.ToString() }, ct); }
        catch (Exception ex) when (ex is not OperationCanceledException) { logger.LogError(ex, "Publishing {Event} for run {Run} failed", typeof(T).Name, run.Id); }
    }
}
