using Gregor.Core.Decoding;
using Gregor.Core.Filtering;
using Gregor.Core.Kafka;

namespace Gregor.Core.Tests;

/// <summary>
/// JavaScript filters: random expressions over random messages agree with a small reference evaluator (a runtime error
/// means "no match"); validation and compilation agree on any input and never run the expression; and the per-message
/// time and memory limits stop a runaway filter with an error that says where, without tripping on ordinary ones.
/// </summary>
public class FilterTests
{
    /// <summary>
    /// A clock that moves forward every time it is read, so "how long did the filter run" is deterministic.
    /// Not thread-safe: give each sample its own.
    /// </summary>
    private sealed class TickingClock(TimeSpan tick) : TimeProvider
    {
        private long _now;
        public override long TimestampFrequency => TimeSpan.TicksPerSecond;
        public override long GetTimestamp() => _now += tick.Ticks;
    }

    private static readonly DateTimeOffset T0 = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);

    // --- Messages ---

    private static readonly Gen<DecodedPayload> Key = Gen.OneOf(
        Gen.Const(new DecodedPayload(PayloadFormat.Empty, "")),
        Gen.OneOf(Gen.Const("order-1"), Gen.Const("order-2"), Gen.Const("k")).Select(k => new DecodedPayload(PayloadFormat.Text, k)),
        Gen.Int[0, 3].Select(i => new DecodedPayload(PayloadFormat.Json, $$"""{"id":{{i}}}""")));

    private static readonly Gen<DecodedPayload> Value = Gen.OneOf(
        Gen.Const(new DecodedPayload(PayloadFormat.Empty, "")),
        Gen.Select(Gen.Int[0, 3].Nullable(), Gen.OneOf(Gen.Const((string?)null), Gen.Const((string?)"A"), Gen.Const((string?)"B")), (n, s) =>
            new DecodedPayload(PayloadFormat.Json, "{" + string.Join(",", new[] { n is int i ? $"\"n\":{i}" : null, s is { } t ? $"\"s\":\"{t}\"" : null }.OfType<string>()) + "}")),
        Gen.Int[0, 3].Select(i => new DecodedPayload(PayloadFormat.Json, $"[{i}]")),
        Gen.Int[0, 3].Select(i => new DecodedPayload(PayloadFormat.Avro, $$"""{"n":{{i}},"s":"A"}""", 1)),
        Gen.Const(new DecodedPayload(PayloadFormat.Text, "plain")),
        Gen.Const(new DecodedPayload(PayloadFormat.Text, "{oops")),
        Gen.Const(new DecodedPayload(PayloadFormat.Binary, "00FF")));

    private static readonly Gen<Dictionary<string, string>> Headers = Gen.Select(
        Gen.OneOf(Gen.Const((string?)null), Gen.Const((string?)"shop"), Gen.Const((string?)"billing")), Gen.Bool,
        (source, trace) =>
        {
            var h = new Dictionary<string, string>();
            if (source is not null) h["source"] = source;
            if (trace) h["trace"] = "x";
            return h;
        });

    private static readonly Gen<KafkaMessage> Messages = Gen.Select(Key, Value, Headers, Gen.Int[0, 3], Gen.Long[0, 3],
        (key, value, headers, partition, offset) => new KafkaMessage("t", partition, offset, T0.AddSeconds(offset), key, value, headers, 1));

    // --- Expressions, with what JavaScript makes of them. null = a runtime error (TypeError), which counts as no match. ---

    public abstract record Expr
    {
        public abstract string Js { get; }
        public abstract bool? Eval(KafkaMessage m);
        public override string ToString() => Js;
    }

    private static object? Parsed(DecodedPayload p) => p.Format switch
    {
        PayloadFormat.Empty or PayloadFormat.Null => null,
        // (object) casts: JsonNode converts implicitly from string, which would turn plain text into a JSON value.
        _ when p.Text.StartsWith('{') || p.Text.StartsWith('[') => (object?)System.Text.Json.Nodes.JsonNode.Parse(p.Text) ?? p.Text,
        _ => (object)p.Text,
    };

    private static object? Parse(DecodedPayload p)
    {
        try { return Parsed(p); }
        catch (System.Text.Json.JsonException) { return p.Text; } // "{oops": JSON.parse fails, the filter gets the string
    }

    /// <summary><c>x.name</c> on what <see cref="Parse"/> returned: null throws, a missing property is undefined.</summary>
    private static (bool Error, int? Number, string? Text) Member(object? x, string name) => x switch
    {
        null => (true, null, null),
        System.Text.Json.Nodes.JsonObject o when o[name] is { } v => (false, v.GetValueKind() == System.Text.Json.JsonValueKind.Number ? v.GetValue<int>() : null,
            v.GetValueKind() == System.Text.Json.JsonValueKind.String ? v.GetValue<string>() : null),
        _ => (false, null, null),
    };

    public sealed record PartitionIs(int P) : Expr
    {
        public override string Js => $"partition === {P}";
        public override bool? Eval(KafkaMessage m) => m.Partition == P;
    }

    public sealed record OffsetAtLeast(long O) : Expr
    {
        public override string Js => $"offset >= {O}";
        public override bool? Eval(KafkaMessage m) => m.Offset >= O;
    }

    public sealed record TimestampBefore(int Seconds) : Expr
    {
        public override string Js => $"timestamp < {T0.AddSeconds(Seconds).ToUnixTimeMilliseconds()}";
        public override bool? Eval(KafkaMessage m) => m.Timestamp < T0.AddSeconds(Seconds);
    }

    public sealed record KeyIs(string K) : Expr
    {
        public override string Js => $"key === '{K}'";
        public override bool? Eval(KafkaMessage m) => Parse(m.Key) is string s && s == K;
    }

    public sealed record KeyStartsWith(string Prefix) : Expr
    {
        public override string Js => $"key.startsWith('{Prefix}')";
        public override bool? Eval(KafkaMessage m) => Parse(m.Key) is string s ? s.StartsWith(Prefix, StringComparison.Ordinal) : null;
    }

    public sealed record KeyId(int N) : Expr
    {
        public override string Js => $"key.id === {N}";
        public override bool? Eval(KafkaMessage m) => Member(Parse(m.Key), "id") is var (error, n, _) && error ? null : n == N;
    }

    public sealed record ValueNAbove(int N) : Expr
    {
        public override string Js => $"value.n > {N}";
        public override bool? Eval(KafkaMessage m) => Member(Parse(m.Value), "n") is var (error, n, _) && error ? null : n > N;
    }

    public sealed record ValueSIs(string S) : Expr
    {
        public override string Js => $"value.s === '{S}'";
        public override bool? Eval(KafkaMessage m) => Member(Parse(m.Value), "s") is var (error, _, s) && error ? null : s == S;
    }

    public sealed record FirstItemIs(int N) : Expr
    {
        public override string Js => $"value[0] === {N}";
        public override bool? Eval(KafkaMessage m) => Parse(m.Value) switch
        {
            null => null,
            System.Text.Json.Nodes.JsonArray a => a.Count > 0 && a[0]!.GetValue<int>() == N,
            _ => false,
        };
    }

    public sealed record HeaderIs(string Name, string V, bool Brackets) : Expr
    {
        public override string Js => Brackets ? $"headers['{Name}'] === '{V}'" : $"headers.{Name} === '{V}'";
        public override bool? Eval(KafkaMessage m) => m.Headers.TryGetValue(Name, out var v) && v == V;
    }

    public sealed record HeaderMissing(string Name) : Expr
    {
        public override string Js => $"headers.{Name} === undefined";
        public override bool? Eval(KafkaMessage m) => !m.Headers.ContainsKey(Name);
    }

    public sealed record HasHeader(string Name) : Expr
    {
        public override string Js => $"'{Name}' in headers";
        public override bool? Eval(KafkaMessage m) => m.Headers.ContainsKey(Name);
    }

    public sealed record And(Expr A, Expr B) : Expr
    {
        public override string Js => $"({A.Js} && {B.Js})";
        public override bool? Eval(KafkaMessage m) => A.Eval(m) switch { null => null, false => false, true => B.Eval(m) };
    }

    public sealed record Or(Expr A, Expr B) : Expr
    {
        public override string Js => $"({A.Js} || {B.Js})";
        public override bool? Eval(KafkaMessage m) => A.Eval(m) switch { null => null, true => true, false => B.Eval(m) };
    }

    public sealed record Not(Expr A) : Expr
    {
        public override string Js => $"!({A.Js})";
        public override bool? Eval(KafkaMessage m) => !A.Eval(m);
    }

    private static readonly Gen<string> HeaderName = Gen.OneOf(Gen.Const("source"), Gen.Const("trace"), Gen.Const("missing"));

    private static readonly Gen<Expr> Atom = Gen.OneOf(
        Gen.Int[0, 3].Select(p => (Expr)new PartitionIs(p)),
        Gen.Long[0, 3].Select(o => (Expr)new OffsetAtLeast(o)),
        Gen.Int[0, 3].Select(s => (Expr)new TimestampBefore(s)),
        Gen.OneOf(Gen.Const("order-1"), Gen.Const("k")).Select(k => (Expr)new KeyIs(k)),
        Gen.Const((Expr)new KeyStartsWith("order")),
        Gen.Int[0, 3].Select(n => (Expr)new KeyId(n)),
        Gen.Int[-1, 3].Select(n => (Expr)new ValueNAbove(n)),
        Gen.OneOf(Gen.Const("A"), Gen.Const("B")).Select(s => (Expr)new ValueSIs(s)),
        Gen.Int[0, 3].Select(n => (Expr)new FirstItemIs(n)),
        Gen.Select(HeaderName, Gen.OneOf(Gen.Const("shop"), Gen.Const("x")), Gen.Bool, (h, v, b) => (Expr)new HeaderIs(h, v, b)),
        HeaderName.Select(h => (Expr)new HeaderMissing(h)),
        HeaderName.Select(h => (Expr)new HasHeader(h)));

    private static Gen<Expr> Expression(int depth) => depth == 0 ? Atom : Gen.Frequency(
        (3, Atom),
        (1, Gen.Select(Expression(depth - 1), Expression(depth - 1), (a, b) => (Expr)new And(a, b))),
        (1, Gen.Select(Expression(depth - 1), Expression(depth - 1), (a, b) => (Expr)new Or(a, b))),
        (1, Expression(depth - 1).Select(a => (Expr)new Not(a))));

    [Fact]
    public void Filters_match_what_the_expression_says()
    {
        var factory = new JsMessageFilterFactory(TimeProvider.System);
        Gen.Select(Expression(3), Messages.Array[1, 8]).Sample((expr, messages) =>
        {
            Assert.Null(factory.Validate(expr.Js));
            var filter = factory.Create(expr.Js)!;
            foreach (var m in messages)
            {
                var expected = expr.Eval(m) == true;
                Assert.True(filter.Matches(m) == expected,
                    $"{expr.Js}\non key {m.Key.Format} '{m.Key.Text}', value {m.Value.Format} '{m.Value.Text}', headers {{{string.Join(", ", m.Headers)}}}, "
                    + $"p{m.Partition}@{m.Offset}: expected {(expected ? "a match" : "no match")} ({expr.Eval(m)?.ToString() ?? "error"})");
            }
        }, iter: 2_000, print: x => x.Item1.Js);
    }

    // --- Validation ---

    private static readonly Gen<string> Soup = Gen.OneOf(
            Gen.OneOf(Gen.Const("value"), Gen.Const(".n"), Gen.Const(" > "), Gen.Const("1"), Gen.Const(" && "), Gen.Const(" || "), Gen.Const("("),
                Gen.Const(")"), Gen.Const("})"), Gen.Const("(function(){"), Gen.Const("while(true){}"), Gen.Const("for(;;);"), Gen.Const("//"),
                Gen.Const("/*"), Gen.Const("*/"), Gen.Const("'"), Gen.Const("\""), Gen.Const("`"), Gen.Const("\n"), Gen.Const(";"), Gen.Const("return "),
                Gen.Const("key"), Gen.Const("headers"), Gen.Const("["), Gen.Const("]"), Gen.Const(" === "), Gen.Const("!"), Gen.Const("x"), Gen.Const(","),
                Gen.Const("=>"), Gen.Const("{"), Gen.Const("}"), Gen.Const("eval('1')"), Gen.Const("'x'.repeat(1 << 28)")),
            TestSupport.Unicode(1, 3))
        .Array[1, 12].Select(string.Concat);

    [Fact]
    public void Validation_and_compilation_agree_and_never_run_the_expression()
    {
        var message = new KafkaMessage("t", 0, 0, T0, new DecodedPayload(PayloadFormat.Text, "k"),
            new DecodedPayload(PayloadFormat.Json, """{"n":1}"""), new Dictionary<string, string>(), 1);
        Soup.Sample(expr =>
        {
            // Every clock read moves 10 ms on: an expression that ran while compiling (a loop) would throw past Validate.
            // One clock per sample: samples run on several threads.
            var factory = new JsMessageFilterFactory(new TickingClock(TimeSpan.FromMilliseconds(10)));
            var problem = factory.Validate(expr);
            IMessageFilter? filter = null;
            try { filter = factory.Create(expr); }
            catch (FilterSyntaxException) { Assert.NotNull(problem); return; }
            Assert.True(problem is null, $"Validate said '{problem}', but it compiled");
            try { filter?.Matches(message); }
            catch (FilterLimitException) { /* a loop: stopped, as it should be */ }
        }, iter: 20_000);
    }

    // --- Limits ---

    private static KafkaMessage At(int partition, long offset) => new("t", partition, offset, T0, new DecodedPayload(PayloadFormat.Text, "k"),
        new DecodedPayload(PayloadFormat.Json, $$"""{"n":{{offset}}}"""), new Dictionary<string, string>(), 1);

    [Fact]
    public void The_time_limit_is_per_message()
        // A cheap filter must never trip, however many messages it sees and however slow each clock read is.
        => Gen.Select(Gen.Int[1, 30], Gen.Int[100, 3_000]).Sample((tickMs, count) =>
        {
            var filter = new JsMessageFilterFactory(new TickingClock(TimeSpan.FromMilliseconds(tickMs))).Create("value.n >= 0 && key === 'k'")!;
            for (var i = 0; i < count; i++) Assert.True(filter.Matches(At(0, i)));
        }, iter: 50);

    [Theory]
    [InlineData("(() => { while (true) {} })()")]
    [InlineData("(() => { for (;;) { try { while (true) {} } catch (e) {} } })()")] // a script can't catch the limit
    public void A_filter_that_never_ends_stops_with_an_error_saying_where(string expression)
    {
        var filter = new JsMessageFilterFactory(new TickingClock(TimeSpan.FromMilliseconds(1))).Create(expression)!;
        var ex = Assert.ThrowsAny<Exception>(() => filter.Matches(At(3, 42)));
        if (ex is FilterLimitException) Assert.Contains("partition 3, offset 42", ex.Message);
        else Assert.Fail($"{ex.GetType().Name}: {ex.Message}");
    }

    [Fact]
    public void Endless_recursion_is_a_runtime_error_not_a_crash()
        => Assert.False(new JsMessageFilterFactory(TimeProvider.System).Create("(function f() { return f(); })()")!.Matches(At(0, 0)));

    [Fact]
    public void A_filter_that_allocates_without_bound_stops_with_an_error()
    {
        // A clock that stands still, so only the memory limit can stop it.
        var filter = new JsMessageFilterFactory(new Microsoft.Extensions.Time.Testing.FakeTimeProvider())
            .Create("(() => { let s = []; while (true) s.push('x'.repeat(1000)); })()")!;
        var ex = Assert.Throws<FilterLimitException>(() => filter.Matches(At(1, 7)));
        Assert.Contains("more than 256 MB on partition 1, offset 7", ex.Message);
    }

    [Fact]
    public void A_huge_string_is_refused_without_allocating_it()
    {
        var filter = new JsMessageFilterFactory(TimeProvider.System).Create("'x'.repeat(1 << 29).length > 0")!;
        var allocated = TestSupport.Allocated(() =>
        {
            try { Assert.False(filter.Matches(At(0, 0))); }
            catch (FilterLimitException) { /* refused: fine too */ }
        });
        Assert.True(allocated < 300_000_000, $"allocated {allocated:N0} bytes");
    }

    // --- Regressions ---

    [Theory]
    [InlineData("1)})(), (function(){ while (true) {} })(), (function(){return (1")] // used to run while compiling
    [InlineData("value.n > 1); (function(){")]
    [InlineData("eval('value.n > 1')")]
    public void An_expression_can_not_escape_the_wrapper_or_compile_code(string expression)
    {
        var factory = new JsMessageFilterFactory(new TickingClock(TimeSpan.FromMilliseconds(100)));
        if (factory.Validate(expression) is not null) return;
        // Compiles (e.g. eval as a plain call): it must then simply not match.
        Assert.False(factory.Create(expression)!.Matches(At(0, 5)));
    }

    [Fact]
    public void An_incomplete_expression_says_so()
        => Assert.Equal("The expression looks incomplete", new JsMessageFilterFactory(TimeProvider.System).Validate("value.n ==="));

    [Theory]
    [InlineData("value.n === )")]
    [InlineData("value..n")]
    public void Other_syntax_errors_say_what_the_parser_found(string expression)
    {
        var message = new JsMessageFilterFactory(TimeProvider.System).Validate(expression);
        Assert.False(string.IsNullOrWhiteSpace(message));
        Assert.NotEqual("The expression looks incomplete", message);
    }

    [Fact]
    public void A_trailing_comment_is_fine()
        => Assert.True(new JsMessageFilterFactory(TimeProvider.System).Create("value.n >= 0 // all of them")!.Matches(At(0, 1)));

    [Fact]
    public void A_runaway_filter_stops_the_read_with_the_error()
    {
        var log = new FakeLog("orders", new Dictionary<int, (long, long, IReadOnlyList<FakeRecord>)>
        {
            [0] = (0, 3, [new FakeRecord(0, 0, T0.UtcDateTime, 0), new FakeRecord(0, 1, T0.UtcDateTime, 1), new FakeRecord(0, 2, T0.UtcDateTime, 2)]),
        });
        var browser = new MessageBrowser(new FakeKafkaClients(log, 1), new PayloadDecoderFactory(new SchemaRegistryClients()),
            new JsMessageFilterFactory(new TickingClock(TimeSpan.FromMilliseconds(1))), new Microsoft.Extensions.Time.Testing.FakeTimeProvider(T0));
        var ex = Assert.ThrowsAny<Exception>(() => Task.Run(async () =>
        {
            await foreach (var _ in browser.BrowseAsync(new BrowseRequest
            {
                ClusterId = Guid.Empty, Topic = "orders", StartFrom = StartFrom.Oldest, Filter = "value.n < 1 || (() => { while (true) {} })()",
            }, TestContext.Current.CancellationToken)) { }
        }, TestContext.Current.CancellationToken).GetAwaiter().GetResult());
        Assert.IsType<FilterLimitException>(ex);
        Assert.Contains("partition 0, offset 1", ex.Message);
    }
}
