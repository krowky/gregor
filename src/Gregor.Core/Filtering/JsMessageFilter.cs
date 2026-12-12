using Acornima;
using Jint;
using Jint.Native;
using Jint.Runtime;

namespace Gregor.Core.Filtering;

/// <summary>
/// Filters messages with a JavaScript boolean expression evaluated by Jint (pure .NET, sandboxed).
/// Available variables: <c>key</c>, <c>value</c> (parsed JSON when possible, else string),
/// <c>headers</c> (object), <c>partition</c>, <c>offset</c>, <c>timestamp</c> (ms since epoch).
/// Example: <c>value.status === 'FAILED' &amp;&amp; headers['source'] === 'billing'</c>
/// </summary>
public sealed class JsMessageFilterFactory(TimeProvider time) : IMessageFilterFactory
{
    /// <summary>
    /// How long a filter may run on one message. Generous, so a garbage-collection pause never trips it; a filter that
    /// needs longer (an endless loop) stops the read with an error instead of silently matching nothing for hours.
    /// </summary>
    public static readonly TimeSpan TimeLimit = TimeSpan.FromSeconds(1);

    /// <summary>How much a filter may allocate on one message (values are at most a few MB of JSON).</summary>
    public const long MemoryLimit = 256L * 1024 * 1024;

    public IMessageFilter? Create(string? expression)
        => string.IsNullOrWhiteSpace(expression) ? null : new JsMessageFilter(expression, time);

    public string? Validate(string? expression)
    {
        if (string.IsNullOrWhiteSpace(expression)) return null;
        try { _ = new JsMessageFilter(expression, time); return null; }
        catch (FilterSyntaxException ex) { return ex.Detail; }
    }
}

internal sealed class JsMessageFilter : IMessageFilter
{
    private readonly Engine _engine;
    private readonly JsValue _predicate;

    public JsMessageFilter(string expression, TimeProvider time)
    {
        // Only a single expression: anything else could close the wrapper function below and run code right here.
        try { new Parser().ParseExpression(expression); }
        catch (ParseErrorException ex)
        {
            var detail = ex.Description;
            throw new FilterSyntaxException(expression,
                detail.StartsWith("Unexpected end of input", StringComparison.Ordinal) ? "The expression looks incomplete" : detail, ex);
        }

        _engine = new Engine(o =>
        {
            o.LimitRecursion(64).LimitMemory(JsMessageFilterFactory.MemoryLimit);
            o.Constraints.Constraints.Add(new PerMessageDeadline(time, JsMessageFilterFactory.TimeLimit));
            o.Host.StringCompilationAllowed = false; // no eval / new Function
        });

        // JSON.parse is the expensive part, so only parse what the expression mentions.
        var usesKey = System.Text.RegularExpressions.Regex.IsMatch(expression, @"\bkey\b");
        var usesValue = System.Text.RegularExpressions.Regex.IsMatch(expression, @"\bvalue\b");

        // Wrap the expression in a function once, so the per-message work is a single call. This only defines the
        // function (the expression was checked to be one expression), so it can't run long.
        _engine.Constraints.Reset();
        try
        {
            _predicate = _engine.Evaluate($$"""
            (function (rawKey, rawValue, headers, partition, offset, timestamp) {
                function parse(s) {
                    if (typeof s !== 'string' || (s[0] !== '{' && s[0] !== '[')) return s;
                    try { return JSON.parse(s); } catch (e) { return s; }
                }
                const key = {{(usesKey ? "parse(rawKey)" : "rawKey")}};
                const value = {{(usesValue ? "parse(rawValue)" : "undefined")}};
                return ({{expression}}
                );
            })
            """);
        }
        catch (JintException ex)
        {
            throw new FilterSyntaxException(expression, ex.Message, ex);
        }
    }

    public bool Matches(KafkaMessage m)
    {
        _engine.Constraints.Reset(); // the time and memory limits are per message
        try
        {
            var result = _engine.Invoke(_predicate,
                RawOrNull(m.Key), RawOrNull(m.Value),
                m.Headers, m.Partition, m.Offset, m.Timestamp.ToUnixTimeMilliseconds());
            return TypeConverter.ToBoolean(result);
        }
        catch (FilterDeadlineException)
        {
            throw new FilterLimitException(
                $"The filter ran longer than {JsMessageFilterFactory.TimeLimit.TotalSeconds:0.#} s on partition {m.Partition}, offset {m.Offset}, so reading stopped. Check it for a loop that never ends.");
        }
        catch (MemoryLimitExceededException)
        {
            throw new FilterLimitException(
                $"The filter used more than {JsMessageFilterFactory.MemoryLimit / (1024 * 1024)} MB on partition {m.Partition}, offset {m.Offset}, so reading stopped.");
        }
        catch (JintException)
        {
            return false; // e.g. "cannot read property of undefined" on messages with a different shape
        }
    }

    private static object? RawOrNull(DecodedPayload p) => p.Format is PayloadFormat.Empty or PayloadFormat.Null ? null : p.Text;

    /// <summary>Jint's own timeout reads the system clock; this one uses the injected <see cref="TimeProvider"/>.</summary>
    private sealed class PerMessageDeadline(TimeProvider time, TimeSpan limit) : Constraint
    {
        private long _start = time.GetTimestamp();

        public override void Check()
        {
            if (time.GetElapsedTime(_start) > limit) throw new FilterDeadlineException();
        }

        public override void Reset() => _start = time.GetTimestamp();
    }

    private sealed class FilterDeadlineException() : Exception("The filter ran too long.");
}

public sealed class FilterSyntaxException(string expression, string detail, Exception inner)
    : Exception($"Invalid filter expression: {detail}", inner)
{
    public string Expression { get; } = expression;
    public string Detail { get; } = detail;
}

/// <summary>A filter ran too long or allocated too much on one message: the read stops, with a message saying where.</summary>
public sealed class FilterLimitException(string message) : Exception(message);
