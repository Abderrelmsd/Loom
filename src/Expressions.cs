using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;

namespace Loom;

/// <summary>Reads values out of the run data by dotted path (<c>input.items.0.sku</c>; a leading <c>$.</c> is allowed).</summary>
internal static class DataPath
{
    public static JsonNode? Resolve(JsonNode? root, string path)
    {
        var p = path.StartsWith("$.", StringComparison.Ordinal) ? path[2..] : path == "$" ? "" : path;
        var node = root;
        if (p.Length == 0) return node;
        foreach (var seg in p.Split('.'))
        {
            node = node switch
            {
                JsonObject o => o.TryGetPropertyValue(seg, out var v) ? v : null,
                JsonArray a when int.TryParse(seg, out var i) && i >= 0 && i < a.Count => a[i],
                _ => null,
            };
            if (node is null) return null;
        }
        return node;
    }
}

internal static partial class Conditions
{
    public static bool Evaluate(ConditionDefinition c, JsonNode? data)
    {
        if (c.All is { Count: > 0 } all) return all.All(x => Evaluate(x, data));
        if (c.Any is { Count: > 0 } any) return any.Any(x => Evaluate(x, data));
        if (string.IsNullOrWhiteSpace(c.Path)) return false;

        var left = DataPath.Resolve(data, c.Path);
        var right = c.Value;
        return c.Op switch
        {
            ConditionOp.Exists => left is not null,
            ConditionOp.Eq => Equal(left, right),
            ConditionOp.Ne => !Equal(left, right),
            ConditionOp.Gt => Compare(left, right) is > 0,
            ConditionOp.Gte => Compare(left, right) is >= 0,
            ConditionOp.Lt => Compare(left, right) is < 0,
            ConditionOp.Lte => Compare(left, right) is <= 0,
            ConditionOp.Contains => Contains(left, right),
            ConditionOp.In => right is JsonArray arr && arr.Any(x => Equal(left, x)),
            _ => false,
        };
    }

    private static bool Equal(JsonNode? a, JsonNode? b)
    {
        if (a is null || b is null) return a is null && b is null;
        if (TryNumber(a, out var x) && TryNumber(b, out var y)) return x == y;
        return JsonNode.DeepEquals(a, b);
    }

    private static int? Compare(JsonNode? a, JsonNode? b)
    {
        if (a is null || b is null) return null;
        if (TryNumber(a, out var x) && TryNumber(b, out var y)) return x.CompareTo(y);
        if (a is JsonValue va && b is JsonValue vb && va.TryGetValue<string>(out var sa) && vb.TryGetValue<string>(out var sb))
            return string.CompareOrdinal(sa, sb) is var c ? Math.Sign(c) : null;
        return null;
    }

    private static bool Contains(JsonNode? left, JsonNode? right) => left switch
    {
        JsonArray arr => arr.Any(x => Equal(x, right)),
        JsonValue v when v.TryGetValue<string>(out var s) && right is JsonValue rv && rv.TryGetValue<string>(out var needle) => s.Contains(needle, StringComparison.Ordinal),
        _ => false,
    };

    private static bool TryNumber(JsonNode n, out double value)
    {
        value = 0;
        if (n is not JsonValue v) return false;
        return v.GetValueKind() == JsonValueKind.Number && double.TryParse(v.ToJsonString(), System.Globalization.NumberStyles.Float, System.Globalization.CultureInfo.InvariantCulture, out value);
    }
}

/// <summary>Resolves <c>{{path}}</c> references in step parameters.</summary>
internal static partial class Templating
{
    [GeneratedRegex(@"\{\{\s*([^{}]+?)\s*\}\}")]
    private static partial Regex Ref();

    public static JsonObject Resolve(JsonObject? parameters, JsonNode data)
        => parameters is null ? new JsonObject() : (JsonObject)Walk(parameters, data)!;

    private static JsonNode? Walk(JsonNode? node, JsonNode data) => node switch
    {
        JsonObject o => new JsonObject(o.Select(kv => KeyValuePair.Create(kv.Key, Walk(kv.Value, data)))),
        JsonArray a => new JsonArray(a.Select(x => Walk(x, data)).ToArray()),
        JsonValue v when v.TryGetValue<string>(out var s) => Interpolate(s, data),
        null => null,
        _ => node.DeepClone(),
    };

    private static JsonNode? Interpolate(string s, JsonNode data)
    {
        var whole = Ref().Match(s);
        if (whole.Success && whole.Length == s.Length) return DataPath.Resolve(data, whole.Groups[1].Value)?.DeepClone();   // keeps the JSON type

        return JsonValue.Create(Ref().Replace(s, m =>
        {
            var v = DataPath.Resolve(data, m.Groups[1].Value);
            return v switch { null => "", JsonValue jv when jv.TryGetValue<string>(out var str) => str, _ => v.ToJsonString() };
        }));
    }
}

internal static partial class WorkflowValidator
{
    [GeneratedRegex(@"^[A-Za-z0-9][A-Za-z0-9._\-]{0,59}$")]
    public static partial Regex NameRegex();

    public static IReadOnlyList<string> Validate(WorkflowDefinition d)
    {
        var errors = new List<string>();
        if (!NameRegex().IsMatch(d.Name ?? "")) errors.Add($"Name '{d.Name}' must be 1-60 chars of letters, digits, '.', '-' or '_'.");
        if (d.Version < 1) errors.Add("Version must be >= 1.");
        if (d.Steps is null || d.Steps.Count == 0) { errors.Add("A workflow needs at least one step."); return errors; }

        var ids = new HashSet<string>(StringComparer.Ordinal);
        foreach (var s in d.Steps) if (string.IsNullOrWhiteSpace(s.Id) || !ids.Add(s.Id)) errors.Add($"Step id '{s.Id}' is empty or duplicated.");
        if (!ids.Contains(d.Start)) errors.Add($"Start step '{d.Start}' does not exist.");

        void Target(StepDefinition s, string what, string? id) { if (id is not null && !ids.Contains(id)) errors.Add($"Step '{s.Id}': {what} '{id}' does not exist."); }
        foreach (var s in d.Steps)
        {
            Target(s, "Next", s.Next); Target(s, "IfTrue", s.IfTrue); Target(s, "IfFalse", s.IfFalse); Target(s, "OnError", s.OnError); Target(s, "OnReject", s.OnReject);
            switch (s.Kind)
            {
                case StepKind.Action when string.IsNullOrWhiteSpace(s.Action): errors.Add($"Step '{s.Id}': action steps need an Action name."); break;
                case StepKind.Condition when s.Condition is null: errors.Add($"Step '{s.Id}': condition steps need a Condition."); break;
                case StepKind.Approval when s.Approval is null: errors.Add($"Step '{s.Id}': approval steps need an Approval definition."); break;
                case StepKind.Wait when s.Wait is null || (s.Wait.Duration is null && string.IsNullOrWhiteSpace(s.Wait.UntilPath)):
                    errors.Add($"Step '{s.Id}': wait steps need a Duration or an UntilPath."); break;
                case StepKind.Wait when s.Wait.Duration is { } duration && duration < TimeSpan.Zero:
                    errors.Add($"Step '{s.Id}': a wait cannot be negative."); break;
                case StepKind.Split when s.Branches is not { Count: > 0 }: errors.Add($"Step '{s.Id}': split steps need at least one branch."); break;
                case StepKind.Split:
                    if (s.Branches.Any(b => b.Weight < 0) || s.Branches.Sum(b => b.Weight) <= 0) errors.Add($"Step '{s.Id}': branch weights must be non-negative and not all zero.");
                    foreach (var b in s.Branches) Target(s, "branch", b.Next);
                    break;
            }
            if (s.Retry is { } r && (r.MaxAttempts < 1 || r.MaxAttempts > 20)) errors.Add($"Step '{s.Id}': Retry.MaxAttempts must be 1-20.");
        }

        foreach (var t in d.Triggers ?? [])
        {
            if (t.Kind == TriggerKind.Event && string.IsNullOrWhiteSpace(t.EventName)) errors.Add("Event triggers need an EventName.");
            if (t.Kind == TriggerKind.Schedule && (string.IsNullOrWhiteSpace(t.Cron) || string.IsNullOrWhiteSpace(t.TenantId))) errors.Add("Schedule triggers need a Cron and the TenantId to run in.");
        }
        return errors;
    }
}
