# Loom

A workflow engine. A workflow is data: a versioned graph of steps with conditions, retries, human approvals and triggers. Loom runs it, saves its state after every step, and resumes it after crashes.

Use it for business processes that span time and people, such as expense approvals, onboarding flows and multi-step integrations.

## Install

```bash
dotnet add package Abderrelmsd.Loom
```

## Quick start

```csharp
services.AddLoom();                 // needs Bedrock (tenant context) and Mesh
services.AddLoomBedrockData();            // durable runs on Bedrock (omit for in-memory)
services.AddLoomRecoveryJob();            // a Metronome job that continues orphaned runs

services.AddWorkflowAction("send-email", async (ctx, ct) => { /* ctx.Parameters, ctx.StepIdempotencyKey */ return null; });

services.AddWorkflow(new WorkflowDefinition("expense", 1, "check", [
    new("check", StepKind.Condition) { Condition = new() { Path = "input.amount", Op = ConditionOp.Gt, Value = 500 }, IfTrue = "approve", IfFalse = "pay" },
    new("approve", StepKind.Approval) { Approval = new() { Approvers = ["cfo"] }, Next = "pay", OnReject = "notify" },
    new("pay", StepKind.Action) { Action = "send-email", Parameters = new() { ["to"] = "{{input.email}}" }, Retry = new() { MaxAttempts = 3 } },
    new("notify", StepKind.Action) { Action = "send-email" },
]) { Triggers = [new() { Kind = TriggerKind.Event, EventName = "expense.submitted" }] });

var run = await engine.StartAsync("expense", input);                       // runs until it finishes or reaches an approval
await engine.ResumeAsync(run.Id, new ApprovalDecision(true, "cfo"));      // wakes it up; nothing polls
```

## Steps

A `WorkflowDefinition` has a name, a version, a start step, steps and triggers, and is plain JSON-serializable data. It is validated when registered (all problems reported at once), and startup fails on an invalid graph. There are five kinds of step:

- **Action** calls a registered `IWorkflowAction` with parameters.
- **Condition** branches on run data (`IfTrue` / `IfFalse`).
- **Approval** pauses until a person decides.
- **Wait** pauses durably for a `Duration`, or until the time at `UntilPath` in the run data (the later of the two), then goes to `Next`.
- **Split** sends each run down one of weighted `Branches`. The branch is chosen from a hash of the run and step ids, so it is uniform across runs and never re-rolled by recovery; it is recorded in `data.splits.{step}`.

Conditions are `path op value` leaves with `All` / `Any` composites. Operators: `Eq`, `Ne`, `Gt`, `Gte`, `Lt`, `Lte`, `Contains`, `In`, `Exists`; numbers compare numerically. Parameters can reference run data with `{{path}}`, and a whole-value reference keeps its JSON type. There is deliberately no scripting language; anything richer belongs in an action.

Loops are allowed but bounded: `MaxStepExecutions` (default 1000) fails a runaway run.

## Versions

Versions are immutable. Registering the same name and version with different content throws; identical content is a no-op. **A run is pinned to the version it started with**, so publishing v2 never changes in-flight runs. New starts use the latest version unless you request one, and only the latest version's triggers are live.

## Running and state

The engine advances a run step by step and saves after each one (status, current step, JSON data, step history, and a revision). Optimistic concurrency on the revision means two instances cannot advance the same run; the loser gets `WorkflowConflictException`.

## Waits

Reaching a wait sets the run to `Waiting` with its `WakeAt`, saves it and returns: nothing holds a thread or a timer. Something must call `WakeAsync(runId)` when it is due:

- Register an `IWorkflowWakeScheduler` to be told each run's wake-up time (for example, to schedule a durable message that calls `WakeAsync` in the run's tenant).
- `WakeDueAsync()` is a cross-tenant sweep over due runs; the recovery job runs it too, so a lost scheduled wake-up is only late, never lost.

An early or repeated `WakeAsync` changes nothing, and a wake-up claims the run through its revision, so two wake-ups cannot both continue it.

## Definitions authored at run time

The registry holds definitions known at startup. Definitions that users author and store (per tenant) come from an `IWorkflowDefinitionSource` (`AddWorkflowDefinitionSource<T>()`), which the engine asks, in the ambient tenant, for any name or version the registry lacks. Returned definitions are validated, and must be immutable per version like registered ones. Triggers of sourced definitions are the host's to wire.

`MigrateAsync(runId, toVersion)` moves an unfinished run to another version at the step with the same id (or one you name), for hosts that let users choose between migrating runs and letting them finish on their version.

## Approvals

Reaching an approval step sets the run to `WaitingApproval`, saves it, publishes `loom.approval-requested`, and returns. Nothing polls. `ResumeAsync(runId, decision)` is the only thing that wakes it. `Approvers` limits who may decide, and a decision on a run that is not waiting is rejected, so no double approval. A rejection follows `OnReject` or ends the run as `Rejected`.

## Retries and errors

Retries are per step with exponential backoff (`MaxAttempts`, `Delay`, `BackoffFactor`, `MaxDelay`). `NonRetryableException` and unknown actions skip retrying. After the last attempt, the run goes to the step's `OnError` step (with the error in `data.error`) or fails.

## Crash recovery

A run left `Running` by a dead instance is picked up by `ResumeStalledAsync`, which the optional Metronome job (`AddLoomRecoveryJob`) calls. Recovery is **at-least-once**: completed steps are not repeated, but the step that was in flight may run again, so actions receive a stable `StepIdempotencyKey` (`runId:stepId`).

## Triggers

- **Event** triggers subscribe to Mesh. The event must carry a tenant; an optional filter applies to the payload, and the event id is the idempotency key, so redelivery is harmless.
- **Schedule** triggers register a Metronome job that starts the run in the trigger's tenant, with the slot as the idempotency key.

## Events

`loom.approval-requested` and `loom.run-finished`. A run's status is one of `Running`, `WaitingApproval`, `Waiting`, `Succeeded`, `Failed`, `Rejected` or `Cancelled`.

## Configuration

Section `Loom`.

| Option | Default | Meaning |
|---|---|---|
| `MaxStepExecutions` | `1000` | Step executions before a run is failed as runaway |
| `DefaultMaxAttempts` | `1` | Attempts for a step with no retry policy |
| `StalledAfter` | `10 min` | How long a `Running` run may be idle before recovery picks it up |
| `RecoveryCron` | `*/5 * * * *` | Schedule of the recovery job |

## Tenancy

Runs are tenant-scoped with Bedrock RLS, and the engine works in the ambient tenant. Only the recovery sweep reads across tenants, using the system context, and then re-enters each run's own tenant.

## Design note

Loom does not use Wolverine internally, which differs from the original spec. The engine is an in-process, persisted state machine; adding a saga framework would create a second source of truth for run state. Reliable cross-instance delivery comes from Relay and Mesh. If durable per-step dispatch across nodes is needed later, `AdvanceAsync` is the single place to hand over to a Wolverine handler.

## Depends on

Metronome, Mesh and Bedrock.
