using Mesh;

namespace Loom;

/// <summary>A run reached an approval step. Signal/Atrium listen to notify the approvers.</summary>
[EventName("loom.approval-requested")]
public sealed record ApprovalRequested(Guid RunId, string Workflow, int Version, string StepId, IReadOnlyList<string> Approvers, string? Description);

/// <summary>A run reached a terminal state.</summary>
[EventName("loom.run-finished")]
public sealed record WorkflowRunFinished(Guid RunId, string Workflow, int Version, WorkflowStatus Status, string? Error);
