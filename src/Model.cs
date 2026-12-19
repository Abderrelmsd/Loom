using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization;

namespace Loom;

public enum StepKind { Action, Condition, Approval, Wait, Split }

public enum ConditionOp { Eq, Ne, Gt, Gte, Lt, Lte, Contains, In, Exists }

public enum TriggerKind { Event, Schedule }

public enum WorkflowStatus { Running = 0, WaitingApproval = 1, Succeeded = 2, Failed = 3, Rejected = 4, Cancelled = 5, Waiting = 6 }

public enum StepOutcome { Succeeded, Failed, BranchedTrue, BranchedFalse, Waiting, Approved, Rejected, Woke, Branched }

/// <summary>Retry with exponential backoff for an action step. <c>MaxAttempts</c> counts the first try.</summary>
public sealed class RetryPolicy
{
    public int MaxAttempts { get; init; } = 1;
    public TimeSpan Delay { get; init; } = TimeSpan.FromSeconds(1);
    public double BackoffFactor { get; init; } = 2.0;
    public TimeSpan MaxDelay { get; init; } = TimeSpan.FromMinutes(5);

    internal TimeSpan DelayFor(int failedAttempt)
    {
        var ms = Delay.TotalMilliseconds * Math.Pow(Math.Max(1.0, BackoffFactor), Math.Max(0, failedAttempt - 1));
        return TimeSpan.FromMilliseconds(Math.Min(ms, MaxDelay.TotalMilliseconds));
    }
}

/// <summary>A leaf comparison (<c>Path Op Value</c>) or a composite (<c>All</c> = AND, <c>Any</c> = OR). Paths address the run data: <c>input.amount</c>, <c>steps.charge.output.id</c>, <c>approvals.review.approved</c>.</summary>
public sealed class ConditionDefinition
{
    public string? Path { get; init; }
    public ConditionOp Op { get; init; } = ConditionOp.Eq;
    public JsonNode? Value { get; init; }
    public List<ConditionDefinition>? All { get; init; }
    public List<ConditionDefinition>? Any { get; init; }
}

/// <summary>A human approval gate. <c>Approvers</c> (principal ids) restricts who may decide; empty = anyone the caller authorised.</summary>
public sealed class ApprovalDefinition
{
    public List<string> Approvers { get; init; } = [];
    public string? Description { get; init; }
}

/// <summary>
/// A durable pause: for <see cref="Duration"/>, or until the time at <see cref="UntilPath"/> in the run data (an ISO 8601 timestamp or date).
/// With both, the later of the two. A time already past continues at once.
/// </summary>
public sealed class WaitDefinition
{
    public TimeSpan? Duration { get; init; }
    public string? UntilPath { get; init; }
}

/// <summary>One branch of a random split: the share of runs (by <see cref="Weight"/> among the branches) that go to <see cref="Next"/>.</summary>
public sealed class SplitBranch
{
    public int Weight { get; init; } = 1;
    public string? Next { get; init; }
    public string? Label { get; init; }
}

public sealed record StepDefinition(string Id, StepKind Kind)
{
    /// <summary>Action steps: the registered action name.</summary>
    public string? Action { get; init; }
    /// <summary>Action parameters. String values may embed <c>{{path}}</c> references into the run data; a value that is exactly one reference keeps its JSON type.</summary>
    public JsonObject? Parameters { get; init; }
    /// <summary>The step that follows (action: on success; approval: when approved). Null ends the run successfully.</summary>
    public string? Next { get; init; }
    public ConditionDefinition? Condition { get; init; }
    public string? IfTrue { get; init; }
    public string? IfFalse { get; init; }
    public RetryPolicy? Retry { get; init; }
    /// <summary>Where to go when an action fails after its retries; without it the run fails.</summary>
    public string? OnError { get; init; }
    public ApprovalDefinition? Approval { get; init; }
    /// <summary>Approval steps: where to go when rejected; without it the run ends as <see cref="WorkflowStatus.Rejected"/>.</summary>
    public string? OnReject { get; init; }
    /// <summary>Wait steps: how long, or until when (then <see cref="Next"/>).</summary>
    public WaitDefinition? Wait { get; init; }
    /// <summary>Split steps: the weighted branches. A run's branch is fixed by its id, so recovery never re-rolls it.</summary>
    public List<SplitBranch>? Branches { get; init; }
}

/// <summary>Starts runs automatically. Event: a Mesh event by name (its payload becomes the run input; the event must carry a tenant). Schedule: a Metronome cron in <see cref="TenantId"/>'s context.</summary>
public sealed class TriggerDefinition
{
    public TriggerKind Kind { get; init; }
    public string? EventName { get; init; }
    /// <summary>Only events whose payload matches start a run.</summary>
    public ConditionDefinition? Filter { get; init; }
    public string? Cron { get; init; }
    public string? TenantId { get; init; }
    public string? TimeZoneId { get; init; }
}

/// <summary>A versioned, serialisable step graph. Versions are immutable once registered; running instances stay on the version they started with.</summary>
public sealed record WorkflowDefinition(string Name, int Version, string Start, IReadOnlyList<StepDefinition> Steps)
{
    public string? Description { get; init; }
    public IReadOnlyList<TriggerDefinition> Triggers { get; init; } = [];

    public StepDefinition? Step(string id) => Steps.FirstOrDefault(s => s.Id == id);

    public string ToJson() => JsonSerializer.Serialize(this, WorkflowJson.Options);
    public static WorkflowDefinition FromJson(string json) => JsonSerializer.Deserialize<WorkflowDefinition>(json, WorkflowJson.Options) ?? throw new WorkflowValidationException(["Empty workflow document."]);
}

public static class WorkflowJson
{
    public static readonly JsonSerializerOptions Options = new(JsonSerializerDefaults.Web)
    {
        Converters = { new JsonStringEnumConverter() },
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
    };
}

public sealed record StepRecord(string StepId, StepKind Kind, StepOutcome Outcome, int Attempts, DateTimeOffset StartedAt, DateTimeOffset FinishedAt, string? Error = null, string? Note = null);

/// <summary>The persisted state of one execution.</summary>
public sealed class WorkflowRun
{
    public Guid Id { get; set; }
    public string TenantId { get; set; } = "";
    public string Workflow { get; set; } = "";
    public int WorkflowVersion { get; set; }
    public WorkflowStatus Status { get; set; }
    public string? CurrentStep { get; set; }
    /// <summary><c>input</c>, <c>steps.{id}.output</c>, <c>approvals.{id}</c>, <c>error</c>.</summary>
    public JsonObject Data { get; set; } = new();
    public List<StepRecord> History { get; set; } = [];
    public string? Error { get; set; }
    public string? IdempotencyKey { get; set; }
    public DateTimeOffset StartedAt { get; set; }
    public DateTimeOffset UpdatedAt { get; set; }
    public DateTimeOffset? FinishedAt { get; set; }
    /// <summary>Optimistic-concurrency revision, incremented by every save.</summary>
    public long Rev { get; set; }
    /// <summary>While <see cref="WorkflowStatus.Waiting"/>: when the wait ends.</summary>
    public DateTimeOffset? WakeAt { get; set; }

    public bool IsFinished => Status is WorkflowStatus.Succeeded or WorkflowStatus.Failed or WorkflowStatus.Rejected or WorkflowStatus.Cancelled;

    public WorkflowRun Clone()
    {
        var c = (WorkflowRun)MemberwiseClone();
        c.Data = (JsonObject)Data.DeepClone();
        c.History = [.. History];
        return c;
    }
}

public sealed record ApprovalDecision(bool Approved, string? DecidedBy = null, string? Comment = null);

public class WorkflowException(string message) : Exception(message);
public sealed class WorkflowValidationException(IReadOnlyList<string> errors) : WorkflowException("Invalid workflow: " + string.Join("; ", errors)) { public IReadOnlyList<string> Errors { get; } = errors; }
public sealed class UnknownWorkflowException(string name, int? version) : WorkflowException(version is null ? $"No workflow named '{name}' is registered." : $"Workflow '{name}' has no registered version {version}.");
public sealed class RunNotFoundException(Guid id) : WorkflowException($"No run {id} in this tenant.");
public sealed class WorkflowConflictException(string message) : WorkflowException(message);
public sealed class InvalidRunStateException(string message) : WorkflowException(message);
public sealed class ApprovalNotPermittedException(string by) : WorkflowException($"'{by}' is not an approver for this step.");
/// <summary>Throw from an action to fail the step immediately, skipping remaining retries.</summary>
public sealed class NonRetryableException(string message, Exception? inner = null) : Exception(message, inner);
