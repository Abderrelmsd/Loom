using System.Text.Json.Nodes;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Bedrock;
using Loom.Data;
using Mesh;
using Metronome;

namespace Loom.Tests;

public sealed class FakeTime(DateTimeOffset now) : TimeProvider
{
    public DateTimeOffset Now { get; set; } = now;
    public override DateTimeOffset GetUtcNow() => Now;
    public void Advance(TimeSpan by) => Now += by;
}

internal sealed class InMemoryLoomDb(InMemoryDatabaseRoot root, string name, ITenantContext ambient) : ILoomDbFactory
{
    private LoomDb Make(ITenantContext t) => new(new DbContextOptionsBuilder<LoomDb>().UseInMemoryDatabase(name, root).AddInterceptors(new TenantSaveChangesInterceptor(t)).Options, t);
    public LoomDb CreateTenant() => Make(ambient);
    public LoomDb CreateSystem() => Make(FixedTenantContext.System);
}

public sealed class Env : IAsyncDisposable
{
    public static readonly DateTimeOffset T0 = new(2026, 3, 15, 10, 0, 0, TimeSpan.Zero);
    public FakeTime Time { get; } = new(T0);
    public ServiceProvider Sp { get; }
    public List<object> Events { get; } = [];
    public List<string> Log { get; } = [];
    public IWorkflowEngine Engine => Sp.GetRequiredService<IWorkflowEngine>();
    public ITenantContextAccessor Tenants => Sp.GetRequiredService<ITenantContextAccessor>();
    public IEventBus Bus => Sp.GetRequiredService<IEventBus>();

    public Env(Action<IServiceCollection>? more = null, bool ef = false)
    {
        var s = new ServiceCollection();
        s.AddLogging(b => b.SetMinimumLevel(LogLevel.None));
        s.AddSingleton<TimeProvider>(Time);
        var ambient = new AmbientTenantContext();
        s.AddSingleton(ambient); s.AddSingleton<ITenantContextAccessor>(ambient); s.AddSingleton<ITenantContext>(ambient);
        s.AddMesh();
        s.AddLoom();
        if (ef)
        {
            s.AddSingleton<ILoomDbFactory>(new InMemoryLoomDb(new InMemoryDatabaseRoot(), Guid.NewGuid().ToString(), ambient));
            s.AddSingleton<IWorkflowStore, EfWorkflowStore>();
        }
        s.AddWorkflowAction("record", (c, _) => { lock (Log) Log.Add($"{c.StepId}:{c.Parameters.ToJsonString()}"); return Task.FromResult<JsonNode?>(new JsonObject { ["ok"] = true, ["echo"] = c.Parameters.DeepClone() }); });
        more?.Invoke(s);
        Sp = s.BuildServiceProvider();
        Bus.SubscribeRaw(null, (e, _) => { lock (Events) Events.Add(e.EventName); return Task.CompletedTask; });
    }

    public ValueTask DisposeAsync() => Sp.DisposeAsync();

    public static StepDefinition Act(string id, string? next = null, JsonObject? p = null, string action = "record") => new(id, StepKind.Action) { Action = action, Next = next, Parameters = p };
    public static WorkflowDefinition Flow(string name, int version, string start, params StepDefinition[] steps) => new(name, version, start, steps);
}

public class ExecutionTests
{
    [Fact]
    public async Task A_linear_workflow_runs_every_step_stores_outputs_and_resolves_templates()
    {
        await using var env = new Env(s => s.AddWorkflow(Env.Flow("onboard", 1, "a",
            Env.Act("a", "b", new JsonObject { ["email"] = "{{input.email}}", ["count"] = "{{input.n}}", ["msg"] = "hi {{input.name}}!" }),
            Env.Act("b", null, new JsonObject { ["prev"] = "{{steps.a.output.ok}}" }))));
        using var _ = env.Tenants.Use("t1");

        var run = await env.Engine.StartAsync("onboard", JsonNode.Parse("""{"email":"a@b.c","n":3,"name":"Ada"}"""));
        Assert.Equal(WorkflowStatus.Succeeded, run.Status);
        Assert.Null(run.CurrentStep);
        Assert.Equal(["a", "b"], run.History.Select(h => h.StepId));
        Assert.Equal("""a:{"email":"a@b.c","count":3,"msg":"hi Ada!"}""", env.Log[0]);       // typed reference keeps the number; embedded reference interpolates
        Assert.Equal("""b:{"prev":true}""", env.Log[1]);
        Assert.Equal(true, (bool)run.Data["steps"]!["a"]!["output"]!["ok"]!);
        Assert.Contains("loom.run-finished", env.Events);
        Assert.Equal(run.Id, (await env.Engine.GetAsync(run.Id)).Id);
    }

    [Fact]
    public async Task Conditions_branch_on_run_data_with_composites()
    {
        var def = Env.Flow("route", 1, "check",
            new StepDefinition("check", StepKind.Condition)
            {
                Condition = new ConditionDefinition { All = [new() { Path = "input.amount", Op = ConditionOp.Gte, Value = 1000 }, new() { Any = [new() { Path = "input.country", Op = ConditionOp.In, Value = new JsonArray("FR", "DE") }, new() { Path = "input.vip", Op = ConditionOp.Exists }] }] },
                IfTrue = "big", IfFalse = "small",
            },
            Env.Act("big"), Env.Act("small"));
        await using var env = new Env(s => s.AddWorkflow(def));
        using var _ = env.Tenants.Use("t1");

        var big = await env.Engine.StartAsync("route", JsonNode.Parse("""{"amount":2500,"country":"FR"}"""));
        var smallAmount = await env.Engine.StartAsync("route", JsonNode.Parse("""{"amount":10,"country":"FR"}"""));
        var wrongCountry = await env.Engine.StartAsync("route", JsonNode.Parse("""{"amount":5000,"country":"US"}"""));
        var vip = await env.Engine.StartAsync("route", JsonNode.Parse("""{"amount":5000,"country":"US","vip":true}"""));

        Assert.Equal(["check", "big"], big.History.Select(h => h.StepId));
        Assert.Equal(StepOutcome.BranchedFalse, smallAmount.History[0].Outcome);
        Assert.Equal("small", smallAmount.History[1].StepId);
        Assert.Equal("small", wrongCountry.History[1].StepId);
        Assert.Equal("big", vip.History[1].StepId);
    }

    [Fact]
    public async Task Failing_actions_retry_with_backoff_then_succeed()
    {
        var attempts = 0;
        await using var env = new Env(s =>
        {
            s.AddWorkflowAction("flaky", (c, _) => ++attempts < 3 ? throw new InvalidOperationException("nope") : Task.FromResult<JsonNode?>(c.Attempt));
            s.AddWorkflow(Env.Flow("retry", 1, "x", Env.Act("x", null, action: "flaky") with { Retry = new RetryPolicy { MaxAttempts = 5, Delay = TimeSpan.FromMilliseconds(1) } }));
        });
        using var _ = env.Tenants.Use("t1");

        var run = await env.Engine.StartAsync("retry");
        Assert.Equal(WorkflowStatus.Succeeded, run.Status);
        Assert.Equal(3, attempts);
        Assert.Equal(3, run.History[0].Attempts);
        Assert.Equal(3, (int)run.Data["steps"]!["x"]!["output"]!);
    }

    [Fact]
    public async Task Exhausted_retries_fail_the_run_unless_an_error_step_is_defined()
    {
        await using var env = new Env(s =>
        {
            s.AddWorkflowAction("boom", (_, _) => throw new InvalidOperationException("kaput"));
            s.AddWorkflow(Env.Flow("fail", 1, "x", Env.Act("x", "never", action: "boom") with { Retry = new RetryPolicy { MaxAttempts = 2, Delay = TimeSpan.FromMilliseconds(1) } }, Env.Act("never")));
            s.AddWorkflow(Env.Flow("handled", 1, "x", Env.Act("x", "never", action: "boom") with { OnError = "cleanup" }, Env.Act("never"), Env.Act("cleanup", null, new JsonObject { ["why"] = "{{error.message}}" })));
            s.AddWorkflow(Env.Flow("fatal", 1, "x", Env.Act("x", null, action: "boom") with { Retry = new RetryPolicy { MaxAttempts = 9, Delay = TimeSpan.FromMilliseconds(1) } }));
        });
        using var _ = env.Tenants.Use("t1");

        var failed = await env.Engine.StartAsync("fail");
        Assert.Equal(WorkflowStatus.Failed, failed.Status);
        Assert.Contains("failed after 2 attempt(s)", failed.Error);
        Assert.Contains("kaput", failed.Error);
        Assert.DoesNotContain(failed.History, h => h.StepId == "never");

        var handled = await env.Engine.StartAsync("handled");
        Assert.Equal(WorkflowStatus.Succeeded, handled.Status);
        Assert.Equal(["x", "cleanup"], handled.History.Select(h => h.StepId));
        Assert.Contains("kaput", env.Log.Single(l => l.StartsWith("cleanup:")));

        var unknownAction = await env.Engine.StartAsync("fail", options: null);
        Assert.NotNull(unknownAction);
    }

    [Fact]
    public async Task Unknown_actions_fail_immediately_without_retrying()
    {
        await using var env = new Env(s => s.AddWorkflow(Env.Flow("w", 1, "x", Env.Act("x", null, action: "missing") with { Retry = new RetryPolicy { MaxAttempts = 5, Delay = TimeSpan.FromSeconds(30) } })));
        using var _ = env.Tenants.Use("t1");
        var run = await env.Engine.StartAsync("w");                                     // would hang for 2+ minutes if it retried
        Assert.Equal(WorkflowStatus.Failed, run.Status);
        Assert.Equal(1, run.History[0].Attempts);
        Assert.Contains("No action named 'missing'", run.Error);
    }

    [Fact]
    public async Task A_loop_in_the_step_graph_is_stopped_by_the_step_limit()
    {
        await using var env = new Env(s => { s.AddLoom(o => o.MaxStepExecutions = 25); s.AddWorkflow(Env.Flow("loop", 1, "a", Env.Act("a", "b"), Env.Act("b", "a"))); });
        using var _ = env.Tenants.Use("t1");
        var run = await env.Engine.StartAsync("loop");
        Assert.Equal(WorkflowStatus.Failed, run.Status);
        Assert.Contains("25 step executions", run.Error);
    }

    [Fact]
    public async Task Starting_with_the_same_idempotency_key_returns_the_same_run()
    {
        await using var env = new Env(s => s.AddWorkflow(Env.Flow("w", 1, "a", Env.Act("a"))));
        using var _ = env.Tenants.Use("t1");
        var one = await env.Engine.StartAsync("w", options: new StartOptions { IdempotencyKey = "evt-1" });
        var two = await env.Engine.StartAsync("w", options: new StartOptions { IdempotencyKey = "evt-1" });
        var other = await env.Engine.StartAsync("w", options: new StartOptions { IdempotencyKey = "evt-2" });
        Assert.Equal(one.Id, two.Id);
        Assert.NotEqual(one.Id, other.Id);
        Assert.Single(env.Log.Where(l => l.StartsWith("a:")).Take(1));
        Assert.Equal(2, env.Log.Count);
    }
}

public class ApprovalTests
{
    private static WorkflowDefinition Expense(int v = 1) => Env.Flow("expense", v, "submit",
        Env.Act("submit", "approve"),
        new StepDefinition("approve", StepKind.Approval) { Approval = new ApprovalDefinition { Approvers = ["boss", "cfo"], Description = "Approve the expense" }, Next = "pay", OnReject = "notify" },
        Env.Act("pay", null, new JsonObject { ["by"] = "{{approvals.approve.by}}" }),
        Env.Act("notify", null, new JsonObject { ["comment"] = "{{approvals.approve.comment}}" }));

    [Fact]
    public async Task A_run_sleeps_at_an_approval_until_resumed_then_continues()
    {
        await using var env = new Env(s => s.AddWorkflow(Expense()));
        using var _ = env.Tenants.Use("t1");

        var run = await env.Engine.StartAsync("expense");
        Assert.Equal(WorkflowStatus.WaitingApproval, run.Status);
        Assert.Equal("approve", run.CurrentStep);
        Assert.Contains("loom.approval-requested", env.Events);
        Assert.DoesNotContain(env.Log, l => l.StartsWith("pay:"));
        Assert.Equal(WorkflowStatus.WaitingApproval, (await env.Engine.GetAsync(run.Id)).Status);   // persisted, nothing polls

        var done = await env.Engine.ResumeAsync(run.Id, new ApprovalDecision(true, "boss", "ok"));
        Assert.Equal(WorkflowStatus.Succeeded, done.Status);
        Assert.Contains("""pay:{"by":"boss"}""", env.Log);
        Assert.Contains(done.History, h => h.StepId == "approve" && h.Outcome == StepOutcome.Approved);
    }

    [Fact]
    public async Task Rejection_follows_the_reject_branch_or_ends_the_run_as_rejected()
    {
        await using var env = new Env(s =>
        {
            s.AddWorkflow(Expense());
            s.AddWorkflow(Env.Flow("plain", 1, "gate", new StepDefinition("gate", StepKind.Approval) { Approval = new ApprovalDefinition(), Next = "after" }, Env.Act("after")));
        });
        using var _ = env.Tenants.Use("t1");

        var routed = await env.Engine.StartAsync("expense");
        var routedDone = await env.Engine.ResumeAsync(routed.Id, new ApprovalDecision(false, "cfo", "too much"));
        Assert.Equal(WorkflowStatus.Succeeded, routedDone.Status);
        Assert.Contains("""notify:{"comment":"too much"}""", env.Log);
        Assert.DoesNotContain(env.Log, l => l.StartsWith("pay:"));

        var plain = await env.Engine.StartAsync("plain");
        var rejected = await env.Engine.ResumeAsync(plain.Id, new ApprovalDecision(false));
        Assert.Equal(WorkflowStatus.Rejected, rejected.Status);
        Assert.DoesNotContain(env.Log, l => l.StartsWith("after:"));
    }

    [Fact]
    public async Task Only_listed_approvers_may_decide_and_only_waiting_runs_can_be_resumed()
    {
        await using var env = new Env(s => s.AddWorkflow(Expense()));
        using var _ = env.Tenants.Use("t1");
        var run = await env.Engine.StartAsync("expense");

        await Assert.ThrowsAsync<ApprovalNotPermittedException>(() => env.Engine.ResumeAsync(run.Id, new ApprovalDecision(true, "intern")));
        await Assert.ThrowsAsync<ApprovalNotPermittedException>(() => env.Engine.ResumeAsync(run.Id, new ApprovalDecision(true)));
        Assert.Equal(WorkflowStatus.WaitingApproval, (await env.Engine.GetAsync(run.Id)).Status);

        await env.Engine.ResumeAsync(run.Id, new ApprovalDecision(true, "boss"));
        await Assert.ThrowsAsync<InvalidRunStateException>(() => env.Engine.ResumeAsync(run.Id, new ApprovalDecision(true, "boss")));   // no double approval
        await Assert.ThrowsAsync<RunNotFoundException>(() => env.Engine.ResumeAsync(Guid.NewGuid(), new ApprovalDecision(true, "boss")));
    }

    [Fact]
    public async Task Cancelling_a_waiting_run_ends_it_and_blocks_resume()
    {
        await using var env = new Env(s => s.AddWorkflow(Expense()));
        using var _ = env.Tenants.Use("t1");
        var run = await env.Engine.StartAsync("expense");
        var cancelled = await env.Engine.CancelAsync(run.Id);
        Assert.Equal(WorkflowStatus.Cancelled, cancelled.Status);
        await Assert.ThrowsAsync<InvalidRunStateException>(() => env.Engine.ResumeAsync(run.Id, new ApprovalDecision(true, "boss")));
        await Assert.ThrowsAsync<InvalidRunStateException>(() => env.Engine.CancelAsync(run.Id));
    }

    [Fact]
    public async Task Runs_stay_on_the_version_they_started_with()
    {
        await using var env = new Env(s => s.AddWorkflow(Expense(1)));
        using var _ = env.Tenants.Use("t1");
        var old = await env.Engine.StartAsync("expense");

        var registry = env.Sp.GetRequiredService<IWorkflowRegistry>();
        registry.Register(Env.Flow("expense", 2, "only", Env.Act("only")));               // a new version arrives while v1 is waiting

        var fresh = await env.Engine.StartAsync("expense");
        Assert.Equal(2, fresh.WorkflowVersion);
        var resumed = await env.Engine.ResumeAsync(old.Id, new ApprovalDecision(true, "boss"));
        Assert.Equal(1, resumed.WorkflowVersion);
        Assert.Contains(resumed.History, h => h.StepId == "pay");
        Assert.Equal(1, (await env.Engine.StartAsync("expense", options: new StartOptions { Version = 1 })).WorkflowVersion);
    }
}

public class DefinitionTests
{
    [Fact]
    public void Broken_graphs_are_rejected_with_every_problem_listed()
    {
        var bad = Env.Flow("bad name!", 0, "nowhere",
            Env.Act("a", "ghost"), Env.Act("a"), new StepDefinition("c", StepKind.Condition), new StepDefinition("d", StepKind.Approval),
            new StepDefinition("e", StepKind.Action));
        var ex = Assert.Throws<WorkflowValidationException>(() => new ServiceCollection().AddWorkflow(bad));
        Assert.Contains(ex.Errors, e => e.Contains("Name"));
        Assert.Contains(ex.Errors, e => e.Contains("Version"));
        Assert.Contains(ex.Errors, e => e.Contains("Start step 'nowhere'"));
        Assert.Contains(ex.Errors, e => e.Contains("'a'") && e.Contains("duplicated"));
        Assert.Contains(ex.Errors, e => e.Contains("Next 'ghost'"));
        Assert.Contains(ex.Errors, e => e.Contains("'c'") && e.Contains("Condition"));
        Assert.Contains(ex.Errors, e => e.Contains("'d'") && e.Contains("Approval"));
        Assert.Contains(ex.Errors, e => e.Contains("'e'") && e.Contains("Action"));
    }

    [Fact]
    public void Definitions_round_trip_through_json_and_versions_are_immutable()
    {
        var def = Env.Flow("w", 1, "a", Env.Act("a", "b", new JsonObject { ["x"] = "{{input.y}}" }) with { Retry = new RetryPolicy { MaxAttempts = 3 } },
            new StepDefinition("b", StepKind.Condition) { Condition = new ConditionDefinition { Path = "input.n", Op = ConditionOp.Gt, Value = 5 }, IfTrue = "a" })
            with { Triggers = [new TriggerDefinition { Kind = TriggerKind.Event, EventName = "x.y" }] };
        var json = def.ToJson();
        Assert.Contains("\"kind\":\"Condition\"", json);
        var back = WorkflowDefinition.FromJson(json);
        Assert.Equal(json, back.ToJson());
        Assert.Equal(3, back.Step("a")!.Retry!.MaxAttempts);

        var registry = new WorkflowRegistry([]);
        registry.Register(def); registry.Register(back);                                   // identical content: fine
        Assert.Throws<WorkflowValidationException>(() => registry.Register(def with { Description = "changed" }));
        registry.Register(def with { Version = 2 });
        Assert.Equal(2, registry.Get("w").Version);
        Assert.Equal(1, registry.Get("w", 1).Version);
        Assert.Equal([2], registry.Latest().Select(d => d.Version));
        Assert.Throws<UnknownWorkflowException>(() => registry.Get("nope"));
    }

    [Fact]
    public void Schedule_triggers_need_a_cron_and_a_tenant()
        => Assert.Throws<WorkflowValidationException>(() => new ServiceCollection().AddWorkflow(
            Env.Flow("w", 1, "a", Env.Act("a")) with { Triggers = [new TriggerDefinition { Kind = TriggerKind.Schedule, Cron = "* * * * *" }] }));
}

public class TriggerTests
{
    [Fact]
    public async Task Mesh_events_start_runs_in_the_events_tenant_filtered_and_idempotently()
    {
        var def = Env.Flow("on-signup", 1, "welcome", Env.Act("welcome", null, new JsonObject { ["who"] = "{{input.email}}" })) with
        {
            Triggers = [new TriggerDefinition { Kind = TriggerKind.Event, EventName = "app.signed-up", Filter = new ConditionDefinition { Path = "plan", Op = ConditionOp.Eq, Value = "pro" } }],
        };
        await using var env = new Env(s => s.AddWorkflow(def));
        foreach (var h in env.Sp.GetServices<Microsoft.Extensions.Hosting.IHostedService>()) await h.StartAsync(default);

        var pro = new EventEnvelope(Guid.NewGuid(), "app.signed-up", """{"email":"a@x.io","plan":"pro"}"""u8.ToArray(), Env.T0, TenantId: "t1");
        await env.Bus.PublishAsync(new Raw("app.signed-up"), new PublishOptions { TenantId = "t1" });   // payload-less noise must not break the host
        var transport = env.Sp.GetRequiredService<IEventTransport>();
        await transport.PublishAsync(pro, default);
        await transport.PublishAsync(pro, default);                                                       // redelivery
        await transport.PublishAsync(pro with { Id = Guid.NewGuid(), Payload = """{"email":"free@x.io","plan":"free"}"""u8.ToArray() }, default);
        await transport.PublishAsync(pro with { Id = Guid.NewGuid(), TenantId = null }, default);         // no tenant: ignored

        using var _ = env.Tenants.Use("t1");
        var runs = await env.Engine.ListAsync("on-signup");
        Assert.Single(runs);
        Assert.Equal("a@x.io", (string)runs[0].Data["input"]!["email"]!);
        Assert.Contains("""welcome:{"who":"a@x.io"}""", env.Log);
        using (env.Tenants.Use("t2")) Assert.Empty(await env.Engine.ListAsync("on-signup"));
    }

    [EventName("app.signed-up")] private sealed record Raw(string Name);

    [Fact]
    public async Task Schedule_triggers_register_a_metronome_job_that_starts_the_workflow_in_its_tenant()
    {
        var def = Env.Flow("nightly", 1, "sweep", Env.Act("sweep")) with { Triggers = [new TriggerDefinition { Kind = TriggerKind.Schedule, Cron = "0 3 * * *", TenantId = "acme", TimeZoneId = "UTC" }] };
        await using var env = new Env(s => { s.AddMetronome(); s.AddWorkflow(def); });

        var metronome = env.Sp.GetRequiredService<IMetronome>();
        var job = Assert.Single(await metronome.ListJobsAsync());
        Assert.Equal("loom:nightly:v1:0", job.Name);
        Assert.Equal("0 3 * * *", job.CronExpression);

        Assert.NotNull(await metronome.TriggerAsync(job.Name));
        using var _ = env.Tenants.Use("acme");
        var run = Assert.Single(await env.Engine.ListAsync("nightly"));
        Assert.Equal(WorkflowStatus.Succeeded, run.Status);
    }

    [Fact]
    public async Task Only_the_latest_versions_schedule_is_live()
    {
        WorkflowDefinition V(int v) => Env.Flow("nightly", v, "sweep", Env.Act("sweep")) with { Triggers = [new TriggerDefinition { Kind = TriggerKind.Schedule, Cron = "0 3 * * *", TenantId = "acme" }] };
        await using var env = new Env(s => { s.AddMetronome(); s.AddWorkflow(V(1)); s.AddWorkflow(V(2)); });
        var metronome = env.Sp.GetRequiredService<IMetronome>();
        await metronome.TriggerAsync("loom:nightly:v1:0");                                   // the old version's job fires but starts nothing
        await metronome.TriggerAsync("loom:nightly:v2:0");
        using var _ = env.Tenants.Use("acme");
        var run = Assert.Single(await env.Engine.ListAsync("nightly"));
        Assert.Equal(2, run.WorkflowVersion);
    }
}

public class DurabilityTests
{
    [Fact]
    public async Task Runs_are_isolated_per_tenant()
    {
        await using var env = new Env(s => s.AddWorkflow(Env.Flow("w", 1, "a", Env.Act("a"))));
        Guid id;
        using (env.Tenants.Use("t1")) id = (await env.Engine.StartAsync("w")).Id;
        using (env.Tenants.Use("t2"))
        {
            await Assert.ThrowsAsync<RunNotFoundException>(() => env.Engine.GetAsync(id));
            Assert.Empty(await env.Engine.ListAsync());
        }
        await Assert.ThrowsAsync<TenantContextMissingException>(() => env.Engine.StartAsync("w"));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_run_interrupted_mid_step_is_recovered_and_finishes(bool ef)
    {
        var interrupt = true;
        var stepStarted = new TaskCompletionSource();
        await using var env = new Env(s =>
        {
            s.AddWorkflowAction("slow", async (c, ct) => { if (interrupt) { interrupt = false; stepStarted.TrySetResult(); await Task.Delay(Timeout.Infinite, ct); } return "done"; });
            s.AddWorkflow(Env.Flow("w", 1, "first", Env.Act("first", "second"), Env.Act("second", "third", action: "slow"), Env.Act("third")));
        }, ef);
        using var _ = env.Tenants.Use("t1");

        using var cts = new CancellationTokenSource();
        var starting = env.Engine.StartAsync("w", options: null, cancellationToken: cts.Token);
        await stepStarted.Task.WaitAsync(TimeSpan.FromSeconds(30));       // wait until the slow step is really running, however long start-up took
        cts.Cancel();                                                     // the "process" goes away mid-step
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => starting);
        var stuck = Assert.Single(await env.Engine.ListAsync("w"));
        Assert.Equal(WorkflowStatus.Running, stuck.Status);
        Assert.Equal("second", stuck.CurrentStep);

        Assert.Equal(0, await env.Engine.ResumeStalledAsync(TimeSpan.FromMinutes(10)));    // too fresh to be considered orphaned
        env.Time.Advance(TimeSpan.FromMinutes(11));
        Assert.Equal(1, await env.Engine.ResumeStalledAsync(TimeSpan.FromMinutes(10)));

        var done = await env.Engine.GetAsync(stuck.Id);
        Assert.Equal(WorkflowStatus.Succeeded, done.Status);
        Assert.Equal(1, env.Log.Count(l => l.StartsWith("first:")));                        // completed steps are not repeated
    }

    [Fact]
    public async Task The_database_store_persists_approvals_and_survives_a_new_engine_instance()
    {
        var db = new InMemoryDatabaseRoot(); var name = Guid.NewGuid().ToString();
        void Configure(IServiceCollection s, ITenantContext ambient)
        {
            s.AddSingleton<ILoomDbFactory>(new InMemoryLoomDb(db, name, ambient));
            s.AddSingleton<IWorkflowStore, EfWorkflowStore>();
            s.AddWorkflow(Env.Flow("expense", 1, "gate", new StepDefinition("gate", StepKind.Approval) { Approval = new ApprovalDefinition(), Next = "pay" }, Env.Act("pay")));
        }
        Guid id;
        await using (var first = new Env(s => Configure(s, first_ambient(s))))
        using (first.Tenants.Use("t1"))
            id = (await first.Engine.StartAsync("expense", JsonNode.Parse("""{"amount":42}"""))).Id;

        await using var second = new Env(s => Configure(s, first_ambient(s)));
        using var _ = second.Tenants.Use("t1");
        var waiting = await second.Engine.GetAsync(id);
        Assert.Equal(WorkflowStatus.WaitingApproval, waiting.Status);
        Assert.Equal(42, (int)waiting.Data["input"]!["amount"]!);
        var done = await second.Engine.ResumeAsync(id, new ApprovalDecision(true, "x"));
        Assert.Equal(WorkflowStatus.Succeeded, done.Status);

        using (second.Tenants.Use("t2")) await Assert.ThrowsAsync<RunNotFoundException>(() => second.Engine.GetAsync(id));
        static ITenantContext first_ambient(IServiceCollection s) => s.First(d => d.ServiceType == typeof(ITenantContext)).ImplementationInstance as ITenantContext ?? throw new InvalidOperationException();
    }

    [Fact]
    public async Task Concurrent_modification_is_detected()
    {
        await using var env = new Env(s => s.AddWorkflow(Env.Flow("w", 1, "gate", new StepDefinition("gate", StepKind.Approval) { Approval = new ApprovalDefinition() })), ef: true);
        using var _ = env.Tenants.Use("t1");
        var run = await env.Engine.StartAsync("w");
        var store = env.Sp.GetRequiredService<IWorkflowStore>();
        var a = (await store.GetAsync(run.Id, default))!; var b = (await store.GetAsync(run.Id, default))!;
        await store.SaveAsync(a, default);
        await Assert.ThrowsAsync<WorkflowConflictException>(() => store.SaveAsync(b, default));
    }
}

public class WaitSplitAndSourceTests
{
    private sealed class Scheduler : IWorkflowWakeScheduler
    {
        public List<(Guid Run, string Tenant, DateTimeOffset At)> Scheduled { get; } = [];
        public Task ScheduleAsync(Guid runId, string tenantId, DateTimeOffset wakeAt, CancellationToken cancellationToken)
        {
            Scheduled.Add((runId, tenantId, wakeAt));
            return Task.CompletedTask;
        }
    }

    private sealed class Source(Dictionary<(string Tenant, string Name, int Version), WorkflowDefinition> defs, ITenantContext tenant) : IWorkflowDefinitionSource
    {
        public ValueTask<WorkflowDefinition?> FindAsync(string name, int? version, CancellationToken cancellationToken)
            => ValueTask.FromResult(defs.Where(d => d.Key.Tenant == tenant.TenantId && d.Key.Name == name && (version is null || d.Key.Version == version))
                .OrderByDescending(d => d.Key.Version).Select(d => (WorkflowDefinition?)d.Value).FirstOrDefault());
    }

    private static StepDefinition Wait(string id, string? next, TimeSpan? duration = null, string? until = null)
        => new(id, StepKind.Wait) { Wait = new WaitDefinition { Duration = duration, UntilPath = until }, Next = next };

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_wait_parks_the_run_until_it_is_due_and_an_early_wake_up_changes_nothing(bool ef)
    {
        var scheduler = new Scheduler();
        await using var env = new Env(s =>
        {
            s.AddSingleton<IWorkflowWakeScheduler>(scheduler);
            s.AddWorkflow(Env.Flow("welcome", 1, "hello", Env.Act("hello", "pause"), Wait("pause", "followup", TimeSpan.FromDays(2)), Env.Act("followup")));
        }, ef);
        using var _ = env.Tenants.Use("t1");

        var run = await env.Engine.StartAsync("welcome");
        Assert.Equal(WorkflowStatus.Waiting, run.Status);
        Assert.Equal(Env.T0.AddDays(2), run.WakeAt);
        Assert.Equal((run.Id, "t1", Env.T0.AddDays(2)), Assert.Single(scheduler.Scheduled));
        Assert.Equal(["hello:{}"], env.Log);

        env.Time.Advance(TimeSpan.FromDays(1));
        Assert.Equal(WorkflowStatus.Waiting, (await env.Engine.WakeAsync(run.Id)).Status);   // early
        using (env.Tenants.UseSystem()) Assert.Equal(0, await env.Engine.WakeDueAsync());

        env.Time.Advance(TimeSpan.FromDays(1));
        var done = await env.Engine.WakeAsync(run.Id);
        Assert.Equal(WorkflowStatus.Succeeded, done.Status);
        Assert.Null(done.WakeAt);
        Assert.Equal(["hello", "pause", "pause", "followup"], done.History.Select(h => h.StepId));
        Assert.Equal(StepOutcome.Woke, done.History[2].Outcome);
        Assert.Equal(WorkflowStatus.Succeeded, (await env.Engine.WakeAsync(run.Id)).Status);  // a repeated wake-up is harmless
        Assert.Equal(2, env.Log.Count);
    }

    [Fact]
    public async Task The_sweep_wakes_due_runs_in_their_own_tenant_and_waits_until_a_date_in_the_data()
    {
        await using var env = new Env(s => s.AddWorkflow(Env.Flow("renewal", 1, "w", Wait("w", "remind", until: "input.renewsOn"), Env.Act("remind"))), ef: true);
        WorkflowRun a, b, past;
        using (env.Tenants.Use("t1")) a = await env.Engine.StartAsync("renewal", JsonNode.Parse("""{"renewsOn":"2026-03-20"}"""));
        using (env.Tenants.Use("t2")) b = await env.Engine.StartAsync("renewal", JsonNode.Parse("""{"renewsOn":"2026-04-01T09:00:00Z"}"""));
        using (env.Tenants.Use("t2")) past = await env.Engine.StartAsync("renewal", JsonNode.Parse("""{"renewsOn":"2020-01-01"}"""));
        Assert.Equal(WorkflowStatus.Succeeded, past.Status);                     // already due: no pause
        Assert.Equal(new DateTimeOffset(2026, 3, 20, 0, 0, 0, TimeSpan.Zero), a.WakeAt);

        env.Time.Now = new DateTimeOffset(2026, 3, 21, 0, 0, 0, TimeSpan.Zero);
        using (env.Tenants.UseSystem()) Assert.Equal(1, await env.Engine.WakeDueAsync());
        using (env.Tenants.Use("t1")) Assert.Equal(WorkflowStatus.Succeeded, (await env.Engine.GetAsync(a.Id)).Status);
        using (env.Tenants.Use("t2")) Assert.Equal(WorkflowStatus.Waiting, (await env.Engine.GetAsync(b.Id)).Status);
    }

    [Fact]
    public async Task A_split_divides_runs_by_weight_and_keeps_each_runs_branch()
    {
        await using var env = new Env(s => s.AddWorkflow(Env.Flow("split", 1, "s",
            new StepDefinition("s", StepKind.Split) { Branches = [new() { Weight = 3, Next = "a", Label = "A" }, new() { Weight = 1, Next = "b", Label = "B" }] },
            Env.Act("a"), Env.Act("b"))));
        using var _ = env.Tenants.Use("t1");
        var runs = new List<WorkflowRun>();
        for (var i = 0; i < 400; i++) runs.Add(await env.Engine.StartAsync("split"));
        var toA = runs.Count(r => r.History.Last().StepId == "a");
        Assert.InRange(toA, 260, 340);                                           // about three quarters
        Assert.All(runs, r => Assert.Equal(r.History.Last().StepId == "a" ? "A" : "B", (string)r.Data["splits"]!["s"]!));
        Assert.Equal(WorkflowEngine.Branch([new() { Weight = 1, Next = "x" }, new() { Weight = 1, Next = "y" }], runs[0].Id, "s").Next,
            WorkflowEngine.Branch([new() { Weight = 1, Next = "x" }, new() { Weight = 1, Next = "y" }], runs[0].Id, "s").Next);
    }

    [Fact]
    public async Task Definitions_can_come_from_a_tenant_source_and_runs_can_move_to_a_new_version()
    {
        var defs = new Dictionary<(string, string, int), WorkflowDefinition>
        {
            [("t1", "journey-1", 1)] = Env.Flow("journey-1", 1, "w", Wait("w", "old", TimeSpan.FromHours(1)), Env.Act("old")),
            [("t1", "journey-1", 2)] = Env.Flow("journey-1", 2, "w", Wait("w", "new", TimeSpan.FromHours(1)), Env.Act("new")),
        };
        await using var env = new Env(s => s.AddSingleton<IWorkflowDefinitionSource>(sp => new Source(defs, sp.GetRequiredService<ITenantContext>())));
        WorkflowRun run;
        using (env.Tenants.Use("t1"))
        {
            run = await env.Engine.StartAsync("journey-1", options: new StartOptions { Version = 1 });
            Assert.Equal(1, run.WorkflowVersion);
            Assert.Equal(2, (await env.Engine.StartAsync("journey-1")).WorkflowVersion);   // latest by default
            await Assert.ThrowsAsync<InvalidRunStateException>(() => env.Engine.MigrateAsync(run.Id, 2, atStep: "missing"));
            var moved = await env.Engine.MigrateAsync(run.Id, 2);
            Assert.Equal((2, "w", WorkflowStatus.Waiting), (moved.WorkflowVersion, moved.CurrentStep, moved.Status));
            env.Time.Advance(TimeSpan.FromHours(2));
            await env.Engine.WakeAsync(run.Id);
        }
        Assert.Contains("new:{}", env.Log);
        Assert.DoesNotContain("old:{}", env.Log);
        using (env.Tenants.Use("t2")) await Assert.ThrowsAsync<UnknownWorkflowException>(() => env.Engine.StartAsync("journey-1")); // another tenant's
    }

    [Fact]
    public void Wait_and_split_steps_are_validated()
    {
        var errors = Assert.Throws<WorkflowValidationException>(() => new ServiceCollection().AddWorkflow(Env.Flow("bad", 1, "w",
            new StepDefinition("w", StepKind.Wait) { Wait = new WaitDefinition() },
            new StepDefinition("s", StepKind.Split) { Branches = [new() { Weight = 0, Next = "nowhere" }] }))).Errors;
        Assert.Contains(errors, e => e.Contains("Duration or an UntilPath", StringComparison.Ordinal));
        Assert.Contains(errors, e => e.Contains("not all zero", StringComparison.Ordinal));
        Assert.Contains(errors, e => e.Contains("'nowhere' does not exist", StringComparison.Ordinal));
    }
}

public class TriggerHostTests
{
    /// <summary>A bus that reports each released subscription, so that a test can stop the host again at that moment.</summary>
    private sealed class StoppingBus : IEventBus, IServiceProvider
    {
        public Action OnRelease { get; set; } = () => { };
        public List<string?> Released { get; } = [];

        public object? GetService(Type serviceType) => serviceType == typeof(IEventBus) ? this : null;
        public Task PublishAsync<TEvent>(TEvent @event, PublishOptions? options = null, CancellationToken cancellationToken = default) where TEvent : notnull => Task.CompletedTask;
        public IDisposable Subscribe<TEvent>(Func<TEvent, EventContext, CancellationToken, Task> handler) where TEvent : notnull => throw new NotSupportedException();
        public IDisposable SubscribeRaw(string? eventName, Func<EventEnvelope, CancellationToken, Task> handler) => new Subscription(this, eventName);

        private sealed class Subscription(StoppingBus bus, string? name) : IDisposable
        {
            public void Dispose()
            {
                if (bus.Released.Count > 10) throw new InvalidOperationException("Released again and again.");
                bus.Released.Add(name);
                bus.OnRelease();
            }
        }
    }

    [Fact]
    public async Task A_second_stop_during_the_first_does_not_fail_and_every_subscription_is_released_once()
    {
        await using var env = new Env(s => s
            .AddWorkflow(Env.Flow("one", 1, "a", Env.Act("a")) with { Triggers = [new TriggerDefinition { Kind = TriggerKind.Event, EventName = "first.happened" }] })
            .AddWorkflow(Env.Flow("two", 1, "a", Env.Act("a")) with { Triggers = [new TriggerDefinition { Kind = TriggerKind.Event, EventName = "second.happened" }] }));
        var bus = new StoppingBus();
        var host = new TriggerHost(env.Sp.GetRequiredService<IWorkflowRegistry>(), bus, env.Tenants,
            env.Sp.GetRequiredService<ILogger<TriggerHost>>());
        bus.OnRelease = () => host.StopAsync(CancellationToken.None).GetAwaiter().GetResult(); // the second stop arrives in the middle of the first

        await host.StartAsync(CancellationToken.None);
        await host.StopAsync(CancellationToken.None);
        await host.StopAsync(CancellationToken.None);

        Assert.Equal(["first.happened", "second.happened"], bus.Released.Order());
    }
}
