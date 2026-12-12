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
public sealed class JsMessageFilterFactory : IMessageFilterFactory
{
    public IMessageFilter? Create(string? expression)
        => string.IsNullOrWhiteSpace(expression) ? null : new JsMessageFilter(expression);

    public string? Validate(string? expression)
    {
        if (string.IsNullOrWhiteSpace(expression)) return null;
        try { _ = new JsMessageFilter(expression); return null; }
        catch (FilterSyntaxException ex)
        {
            // Positions refer to the wrapper function, not what the user typed, so drop them.
            var msg = System.Text.RegularExpressions.Regex.Replace(ex.InnerException?.Message ?? ex.Message, @"\s*\(<anonymous>:\d+:\d+\)", "");
            return msg == "Unexpected token ')'" ? "The expression looks incomplete" : msg;
        }
    }
}

internal sealed class JsMessageFilter : IMessageFilter
{
    private readonly Engine _engine;
    private readonly JsValue _predicate;

    public JsMessageFilter(string expression)
    {
        _engine = new Engine(o => o
            .TimeoutInterval(TimeSpan.FromMilliseconds(100))
            .LimitRecursion(64));

        // JSON.parse is the expensive part, so only parse what the expression mentions.
        var usesKey = System.Text.RegularExpressions.Regex.IsMatch(expression, @"\bkey\b");
        var usesValue = System.Text.RegularExpressions.Regex.IsMatch(expression, @"\bvalue\b");

        // Wrap the user expression in a function once, so parse errors surface before any message is read.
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
                return ({{expression}});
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
        try
        {
            var result = _engine.Invoke(_predicate,
                RawOrNull(m.Key), RawOrNull(m.Value),
                m.Headers, m.Partition, m.Offset, m.Timestamp.ToUnixTimeMilliseconds());
            return TypeConverter.ToBoolean(result);
        }
        catch (Exception ex) when (ex is JintException or TimeoutException)
        {
            return false; // e.g. "cannot read property of undefined" on messages with a different shape
        }
    }

    private static object? RawOrNull(DecodedPayload p) => p.Format is PayloadFormat.Empty ? null : p.Text;
}

public sealed class FilterSyntaxException(string expression, string detail, Exception inner)
    : Exception($"Invalid filter expression: {detail}", inner)
{
    public string Expression { get; } = expression;
}
