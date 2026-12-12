using System.Text.Json;
using Gregor.Core.Decoding;
using Gregor.Core.Filtering;
using Gregor.Core.Kafka;
using Microsoft.Extensions.Time.Testing;

namespace Gregor.Core.Tests;

/// <summary>
/// Browsing random topics (offset gaps, retention, out-of-order timestamps) with random requests, through a consumer
/// that behaves like librdkafka at its least convenient. What comes back must be in the log, match the filter, respect
/// the limit and the start position; "Load older" pages must never repeat or skip a message.
/// </summary>
public class BrowseTests
{
    private static readonly DateTime T0 = new(2026, 12, 12, 10, 0, 0, DateTimeKind.Utc);
    private static readonly string?[] Filters = [null, "value.n % 3 === 0", "value.n < 2"];

    internal sealed record Scenario(FakeLog Log, BrowseRequest Request, int Seed)
    {
        public override string ToString() =>
            $"\n{Log}\n  request: {Request.StartFrom}, limit {Request.Limit}, max scanned {Request.MaxScanned}, filter {Request.Filter ?? "none"}, "
            + $"partition {Request.Partition?.ToString() ?? "all"}, offset {Request.Offset}, time {Request.Timestamp:HH:mm:ss}, "
            + $"start offsets {(Request.StartOffsets is { } so ? string.Join(" ", so.Select(x => $"p{x.Key}@{x.Value}")) : "none")}\n  seed {Seed}";
    }

    private static Gen<(long Low, long High, IReadOnlyList<FakeRecord> Records)> AnyPartition(int partition) =>
        from low in Gen.Frequency((3, Gen.Const(0L)), (1, Gen.Long[1, 5]))
        from steps in Gen.Select(
            Gen.Frequency((6, Gen.Const(1L)), (1, Gen.Long[2, 4])),                   // offset gaps
            Gen.Frequency((6, Gen.Int[1, 10]), (1, Gen.Int[-30, 0])),                  // timestamps mostly grow
            Gen.Int[0, 9]).Array[0, 25]
        from trailingGap in Gen.Frequency((4, Gen.Const(0L)), (1, Gen.Long[1, 2])) // e.g. a transaction marker at the end
        select Build(partition, low, steps, trailingGap);

    private static (long, long, IReadOnlyList<FakeRecord>) Build(int partition, long low, (long Step, int Seconds, int N)[] steps, long trailingGap)
    {
        var records = new List<FakeRecord>();
        long offset = low - 1;
        var time = T0;
        foreach (var (step, seconds, n) in steps)
        {
            offset += step;
            time = time.AddSeconds(seconds);
            records.Add(new FakeRecord(partition, offset, time, n));
        }
        return (low, offset + 1 + trailingGap, records);
    }

    /// <summary>One to four partitions.</summary>
    private static readonly Gen<FakeLog> AnyLog = Gen.Int[1, 4].SelectMany(count =>
        Enumerable.Range(0, count).Select(AnyPartition).Aggregate(
            Gen.Const(new Dictionary<int, (long Low, long High, IReadOnlyList<FakeRecord> Records)>()),
            (gen, partition) => Gen.Select(gen, partition, (d, p) => new Dictionary<int, (long Low, long High, IReadOnlyList<FakeRecord> Records)>(d) { [d.Count] = p }))
        .Select(d => new FakeLog("orders", d)));

    private static readonly Gen<Scenario> AnyScenario =
        from log in AnyLog
        from startFrom in Gen.OneOf(StartFrom.Oldest, StartFrom.Newest, StartFrom.Offset, StartFrom.Timestamp)
        from limit in Gen.Frequency((2, Gen.Int[1, 5]), (2, Gen.Int[6, 30]), (1, Gen.Const(500)))
        from filter in Gen.Int[0, Filters.Length - 1].Select(i => Filters[i])
        from maxScanned in Gen.Frequency((3, Gen.Const(100_000)), (1, Gen.Int[1, 30]))
        from partition in Gen.Frequency((3, Gen.Const((int?)null)), (1, Gen.Int[0, log.Partitions.Count - 1].Select(p => (int?)p)))
        from offset in Gen.Frequency((3, Gen.Long[0, 40].Select(o => (long?)o)), (1, Gen.Long[-5, -1].Select(o => (long?)o)), (1, Gen.Const((long?)null)))
        from timestamp in Gen.Frequency((4, Gen.Int[-60, 300].Select(s => (DateTimeOffset?)new DateTimeOffset(T0.AddSeconds(s)))),
            (1, Gen.Const((DateTimeOffset?)null)))
        // Per-partition start offsets ("Browse unconsumed"), for some partitions; only used when starting from an offset.
        from startOffsets in Gen.Frequency((3, Gen.Const((Dictionary<int, long>?)null)), (1,
            Gen.Select(Gen.Bool.Array[log.Partitions.Count], Gen.Long[-5, 40].Array[log.Partitions.Count], (pick, at) =>
                (Dictionary<int, long>?)Enumerable.Range(0, pick.Length).Where(i => pick[i]).ToDictionary(i => i, i => at[i]))))
        from seed in Gen.Int
        select new Scenario(log, new BrowseRequest
        {
            ClusterId = Guid.Empty, Topic = log.Topic, StartFrom = startFrom, Limit = limit, Filter = filter, MaxScanned = maxScanned,
            Partition = partition, Offset = offset, Timestamp = timestamp, StartOffsets = startOffsets,
        }, seed);

    // --- Running a browse ---

    private sealed record Page(List<KafkaMessage> Messages, BrowseStats Stats);

    private static MessageBrowser Browser(FakeKafkaClients clients)
    {
        // "Now" for a time search without a time: a minute after the last message.
        var clock = new FakeTimeProvider(new DateTimeOffset(T0.AddMinutes(10)));
        return new MessageBrowser(clients, new PayloadDecoderFactory(new SchemaRegistryClients()), new JsMessageFilterFactory(clock), clock);
    }

    private static Page Browse(Scenario s, BrowseRequest request) => Browse(new FakeKafkaClients(s.Log, s.Seed), request, stallAllowed: false);

    private static Page Browse(FakeKafkaClients clients, BrowseRequest request, bool stallAllowed)
    {
        var browser = Browser(clients);
        BrowseStats? stats = null;
        var messages = Task.Run(async () =>
        {
            var list = new List<KafkaMessage>();
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            await foreach (var m in browser.BrowseAsync(request with { OnCompleted = x => stats = x }, timeout.Token)) list.Add(m);
            return list;
        }).GetAwaiter().GetResult();
        // Offsets can have gaps up to the end, so the message at end-1 may never come: a partition that got there must be
        // seen as done, not waited on until the stall timeout (15 s on a real broker, every time).
        if (!stallAllowed)
            Check(clients.Consumers.All(c => c.MostEmptyPollsInARow < 20),
                $"The browse waited {clients.Consumers.Max(c => c.MostEmptyPollsInARow)} empty polls for a partition that was done.");
        return new Page(messages, stats ?? throw new InvalidOperationException("The browse finished without reporting its stats."));
    }

    // --- What should come back ---

    private static bool Matches(string? filter, FakeRecord r) => filter switch
    {
        null => true,
        "value.n % 3 === 0" => r.N % 3 == 0,
        "value.n < 2" => r.N < 2,
        _ => throw new ArgumentException(filter),
    };

    private static IEnumerable<int> SelectedPartitions(Scenario s) => s.Request switch
    {
        { Partition: int p } => [p],
        { StartFrom: StartFrom.Offset, StartOffsets: { Count: > 0 } starts } => starts.Keys.Order(),
        _ => s.Log.Partitions.Keys.Order(),
    };

    /// <summary>Where a forward browse (Oldest, Offset, Timestamp) starts in a partition.</summary>
    private static long ForwardStart(Scenario s, int partition)
    {
        var (low, high, records) = s.Log.Partitions[partition];
        var r = s.Request;
        return r.StartFrom switch
        {
            StartFrom.Oldest => low,
            StartFrom.Offset => Math.Clamp(r.StartOffsets is { } starts && starts.TryGetValue(partition, out var so) ? so : r.Offset ?? low, low, high),
            StartFrom.Timestamp => records.FirstOrDefault(x => x.Timestamp >= (r.Timestamp?.UtcDateTime ?? T0.AddMinutes(10)))?.Offset ?? high,
            _ => throw new ArgumentException(r.StartFrom.ToString()),
        };
    }

    private static FakeRecord Find(Scenario s, KafkaMessage m)
    {
        if (!s.Log.Partitions.TryGetValue(m.Partition, out var p)) throw new Xunit.Sdk.XunitException($"Unknown partition {m.Partition}.");
        var record = p.Records.SingleOrDefault(r => r.Offset == m.Offset)
            ?? throw new Xunit.Sdk.XunitException($"p{m.Partition}@{m.Offset} isn't in the log.");
        var n = JsonDocument.Parse(m.Value.Text).RootElement.GetProperty("n").GetInt32();
        if (n != record.N) throw new Xunit.Sdk.XunitException($"p{m.Partition}@{m.Offset} came back with the wrong value.");
        return record;
    }

    private static void Check(bool condition, string message)
    {
        if (!condition) throw new Xunit.Sdk.XunitException(message);
    }

    private static string Show(IEnumerable<FakeRecord> records) => "[" + string.Join(" ", records.OrderBy(r => r.Partition).ThenBy(r => r.Offset)) + "]";

    private static List<FakeRecord> CheckPage(Scenario s, BrowseRequest request, Page page)
    {
        var records = page.Messages.Select(m => Find(s, m)).ToList();
        Check(records.Distinct().Count() == records.Count, $"A message came back twice: {Show(records)}");
        Check(records.Count <= request.Limit, $"{records.Count} messages for a limit of {request.Limit}.");
        Check(records.All(r => SelectedPartitions(s).Contains(r.Partition)), $"A message from another partition: {Show(records)}");
        Check(records.All(r => Matches(request.Filter, r)), $"A message that doesn't match the filter: {Show(records)}");
        Check(page.Stats.Matched == records.Count, $"Stats say {page.Stats.Matched} matched, {records.Count} came back.");
        Check(page.Stats.Scanned <= Math.Max(1, request.MaxScanned), $"Scanned {page.Stats.Scanned} for a scan limit of {request.MaxScanned}.");
        return records;
    }

    // --- Properties ---

    [Fact]
    public void Forward_browsing_returns_the_first_matches_from_the_start_position()
        => AnyScenario.Where(s => s.Request.StartFrom != StartFrom.Newest).Sample(s =>
        {
            var page = Browse(s, s.Request);
            var records = CheckPage(s, s.Request, page);
            var stoppedByScanLimit = page.Stats.Scanned >= s.Request.MaxScanned;

            // Ranges: every selected partition that has something from the start position on, read from there to the end.
            var expectedRanges = SelectedPartitions(s)
                .Select(p => (p, Start: ForwardStart(s, p), s.Log.Partitions[p].High))
                .Where(x => x.Start < x.High)
                .ToDictionary(x => x.p, x => (x.Start, End: x.High));
            Check(page.Stats.Ranges.Count == expectedRanges.Count && expectedRanges.All(x => page.Stats.Ranges.TryGetValue(x.Key, out var r) && r == x.Value),
                $"Ranges {string.Join(" ", page.Stats.Ranges)}, expected {string.Join(" ", expectedRanges)}.");
            // Older: something in the log is below where a read partition started.
            var older = expectedRanges.Any(x => x.Value.Start > s.Log.Partitions[x.Key].Low);
            Check(page.Stats.HasOlder == older, $"HasOlder is {page.Stats.HasOlder}, expected {older}.");

            foreach (var p in SelectedPartitions(s))
            {
                var expected = s.Log.Partitions[p].Records.Where(r => r.Offset >= ForwardStart(s, p) && Matches(s.Request.Filter, r)).ToList();
                var got = records.Where(r => r.Partition == p).OrderBy(r => r.Offset).ToList();
                // Partitions are read in parallel, so the limit can cut each one at a different place, but never leave a hole.
                Check(got.SequenceEqual(expected.Take(got.Count)),
                    $"Partition {p}: got {Show(got)}, expected the start of {Show(expected)}.");
                if (records.Count < s.Request.Limit && !stoppedByScanLimit)
                    Check(got.Count == expected.Count, $"Partition {p}: got {Show(got)} of {Show(expected)}, and the limit wasn't reached.");
            }
        }, iter: 1_500, threads: 1);

    [Fact]
    public void Load_older_pages_never_repeat_or_skip_a_message()
        => AnyScenario.Where(s => s.Request.StartFrom == StartFrom.Newest).Sample(s =>
        {
            var all = s.Log.All.Where(r => SelectedPartitions(s).Contains(r.Partition) && Matches(s.Request.Filter, r)).ToList();
            var seen = new List<FakeRecord>();
            var request = s.Request;
            var pages = new List<List<FakeRecord>>();

            for (var i = 0; ; i++)
            {
                Check(i < 200, $"Still offering older messages after 200 pages; shown {Show(seen)} of {Show(all)}.");
                var page = Browse(s, request);
                var records = CheckPage(s, request, page);
                Check(!records.Intersect(seen).Any(), $"Page {i + 1} repeats {Show(records.Intersect(seen))}.");

                // Older means older: within a partition, a page is entirely below the pages before it.
                foreach (var r in records)
                    Check(seen.Where(x => x.Partition == r.Partition).All(x => x.Offset > r.Offset),
                        $"Page {i + 1} has {r}, which isn't older than what earlier pages showed in its partition.");

                // A page that isn't full means nothing older is left, unless the scan limit stopped it.
                if (records.Count < request.Limit && page.Stats.Scanned < request.MaxScanned)
                    Check(!page.Stats.HasOlder, $"Page {i + 1} has only {records.Count} of {request.Limit}, yet there is more to load.");

                seen.AddRange(records);
                pages.Add(records);
                if (!page.Stats.HasOlder) break;
                request = s.Request with { EndBefore = page.Stats.OlderPageBounds(s.Log.Partitions.Keys) };
            }

            var missed = all.Except(seen).ToList();
            Check(missed.Count == 0, $"Nothing older to load, but these were never shown: {Show(missed)}. "
                                     + $"Pages: {string.Join(" | ", pages.Select(Show))}");
        }, iter: 1_500, threads: 1);

    // --- Regressions: the cases the properties found ---

    private static FakeLog Log(params (long Low, long High, (long Offset, int Seconds, int N)[] Records)[] partitions)
        => new("orders", partitions.Select((p, i) => (i, p)).ToDictionary(x => x.i, x => (x.p.Low, x.p.High,
            (IReadOnlyList<FakeRecord>)x.p.Records.Select(r => new FakeRecord(x.i, r.Offset, T0.AddSeconds(r.Seconds), r.N)).ToList())));

    private static (List<FakeRecord> Shown, int Pages) LoadAllPages(FakeLog log, int limit, string? filter = null, int maxScanned = 100_000)
    {
        var s = new Scenario(log, new BrowseRequest
        {
            ClusterId = Guid.Empty, Topic = log.Topic, StartFrom = StartFrom.Newest, Limit = limit, Filter = filter, MaxScanned = maxScanned,
        }, 42);
        var shown = new List<FakeRecord>();
        var request = s.Request;
        for (var pages = 1; pages <= 50; pages++)
        {
            var page = Browse(s, request);
            shown.AddRange(CheckPage(s, request, page));
            if (!page.Stats.HasOlder) return (shown, pages);
            request = s.Request with { EndBefore = page.Stats.OlderPageBounds(log.Partitions.Keys) };
        }
        throw new Xunit.Sdk.XunitException($"Still offering older messages after 50 pages; shown {Show(shown)}.");
    }

    [Fact]
    public void A_filtered_page_that_read_the_whole_topic_has_nothing_older()
    {
        var (shown, pages) = LoadAllPages(Log((0, 3, [(0, 9, 4), (1, 16, 3), (2, 20, 0)])), limit: 500, filter: "value.n < 2");
        Assert.Equal(1, pages);
        Assert.Single(shown);
    }

    [Fact]
    public void Load_older_stops_where_retention_deleted_the_start()
    {
        // Two pages, and no third, empty one: "Load older" turns off once the oldest message still in the log is shown.
        var (shown, pages) = LoadAllPages(Log((3, 6, [(3, 1, 0), (4, 2, 0), (5, 3, 0)])), limit: 2);
        Assert.Equal(3, shown.Count);
        Assert.Equal(2, pages);
    }

    [Fact]
    public void Out_of_order_timestamps_lose_no_message()
    {
        // In partition 0, offset 1 has the newest timestamp and offset 2 an old one: the newest 3 by time leave out
        // p0@2, which must still turn up on the next page.
        var log = Log((0, 3, [(0, 5, 0), (1, 30, 0), (2, 10, 0)]), (0, 2, [(0, 25, 0), (1, 26, 0)]));
        var (shown, _) = LoadAllPages(log, limit: 3, filter: "value.n < 2");
        Assert.Equal(5, shown.Count);
    }

    [Fact]
    public void The_scan_limit_stopping_mid_window_loses_no_message()
    {
        var log = Log((0, 10, Enumerable.Range(0, 10).Select(o => ((long)o, o, o == 9 ? 0 : 5)).ToArray()));
        var (shown, _) = LoadAllPages(log, limit: 5, filter: "value.n < 2", maxScanned: 3);
        Assert.Equal([9L], shown.Select(r => r.Offset));
    }

    // --- Reading no more than needed ---

    private static FakeLog Big(int partitions, int count, Func<long, int> n)
        => Log([.. Enumerable.Range(0, partitions).Select(_ => (0L, (long)count, Enumerable.Range(0, count).Select(o => ((long)o, o, n(o))).ToArray()))]);

    private static BrowseRequest Newest(FakeLog log, int limit, string? filter = null)
        => new() { ClusterId = Guid.Empty, Topic = log.Topic, StartFrom = StartFrom.Newest, Limit = limit, Filter = filter };

    [Fact]
    public void Newest_reads_an_even_share_of_the_limit_from_each_partition()
    {
        // 10 from 3 partitions: the first window takes 4 from each, and nothing more is read.
        var log = Big(3, 1_000, _ => 0);
        var page = Browse(new FakeKafkaClients(log, 1), Newest(log, 10), stallAllowed: false);
        Assert.Equal(10, page.Messages.Count);
        Assert.Equal(12, page.Stats.Scanned);
    }

    [Fact]
    public void Newest_widens_its_window_by_four_until_it_has_enough()
    {
        // Two matches, at offsets 950 and 900: windows of 2, 8, 32 and 128 below the end find both, so 170 are read
        // rather than the whole topic.
        var log = Big(1, 1_000, o => o is 950 or 900 ? 0 : 5);
        var page = Browse(new FakeKafkaClients(log, 1), Newest(log, 2, "value.n < 2"), stallAllowed: false);
        Assert.Equal([900L, 950L], page.Messages.Select(m => m.Offset).Order());
        Assert.Equal(170, page.Stats.Scanned);
        Assert.Equal(830, page.Stats.Ranges[0].Start);
    }

    [Theory]
    [InlineData(StartFrom.Oldest)]
    [InlineData(StartFrom.Newest)]
    public async Task A_broker_that_stops_answering_ends_the_browse_with_an_error_after_the_stall_timeout(StartFrom from)
    {
        // Nothing for 15 s (60 polls of 250 ms): stop instead of waiting forever, and say so. Reporting the partitions as
        // read would make "Load older" continue below offsets that were never shown.
        var log = Big(1, 5, _ => 0);
        var clients = new FakeKafkaClients(log, 1) { Silent = true };
        BrowseStats? stats = null;
        var request = new BrowseRequest { ClusterId = Guid.Empty, Topic = log.Topic, StartFrom = from, OnCompleted = s => stats = s };
        await Assert.ThrowsAsync<TimeoutException>(async () =>
        {
            await foreach (var _ in Browser(clients).BrowseAsync(request, TestContext.Current.CancellationToken)) { }
        });
        Assert.Null(stats);
        Assert.Equal(60, clients.Consumers.Single().Polls);
    }

    [Fact]
    public void Progress_is_reported_every_20000_messages_with_the_matches_so_far()
    {
        var log = Big(1, 40_000, o => (int)(o % 3));
        var progress = new List<(int Scanned, int Matched)>();
        var request = new BrowseRequest
        {
            ClusterId = Guid.Empty, Topic = log.Topic, StartFrom = StartFrom.Oldest, Limit = 100_000, Filter = "value.n < 2",
            OnProgress = (scanned, matched) => progress.Add((scanned, matched)),
        };
        Browse(new FakeKafkaClients(log, 1), request, stallAllowed: false);
        // One partition is read in order, so after N messages the matches are those among offsets 0..N-1.
        Assert.Equal([(20_000, 13_334), (40_000, 26_667)], progress);
    }

    // --- Errors and stopping early ---

    [Fact]
    public async Task A_read_error_reaches_the_caller()
    {
        var log = Big(1, 5, _ => 0);
        var browser = Browser(new FakeKafkaClients(log, 1));
        var request = new BrowseRequest { ClusterId = Guid.Empty, Topic = log.Topic, StartFrom = StartFrom.Oldest, Partition = 7 };
        var error = await Assert.ThrowsAsync<Confluent.Kafka.KafkaException>(async () =>
        {
            await foreach (var _ in browser.BrowseAsync(request, TestContext.Current.CancellationToken)) { }
        });
        Assert.Equal(Confluent.Kafka.ErrorCode.UnknownTopicOrPart, error.Error.Code);
    }

    [Fact]
    public async Task Stopping_early_stops_the_reading_thread_and_releases_the_consumer()
    {
        // More messages than the 1,000 buffered: a reader left running would block on the full buffer forever.
        var log = Big(1, 5_000, _ => 0);
        var clients = new FakeKafkaClients(log, 1);
        var request = new BrowseRequest { ClusterId = Guid.Empty, Topic = log.Topic, StartFrom = StartFrom.Oldest, Limit = 5_000 };
        await foreach (var _ in Browser(clients).BrowseAsync(request, TestContext.Current.CancellationToken)) break;
        await clients.Consumers.Single().Disposed.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task Cancelling_stops_even_with_messages_still_buffered()
    {
        var log = Big(1, 5_000, _ => 0);
        var clients = new FakeKafkaClients(log, 1);
        var request = new BrowseRequest { ClusterId = Guid.Empty, Topic = log.Topic, StartFrom = StartFrom.Oldest, Limit = 5_000 };
        using var cts = new CancellationTokenSource();
        var messages = Browser(clients).BrowseAsync(request, cts.Token).GetAsyncEnumerator(TestContext.Current.CancellationToken);
        try
        {
            Assert.True(await messages.MoveNextAsync());
            // A third message was fetched, so the second one is waiting in the buffer.
            Assert.True(SpinWait.SpinUntil(() => clients.Consumers.Count == 1 && clients.Consumers[0].Served >= 3, TimeSpan.FromSeconds(10)));
            cts.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await messages.MoveNextAsync());
        }
        finally { await messages.DisposeAsync(); }
    }

    // --- What a message keeps ---

    private static readonly Gen<byte[]?> AnyBytes = Gen.OneOf(
        Gen.Const((byte[]?)null),
        Gen.Const((byte[]?)[]),
        TestSupport.Unicode(1, 20, loneSurrogates: false).Select(t => (byte[]?)System.Text.Encoding.UTF8.GetBytes(t)),
        Gen.OneOf(Gen.Const("""{"a":1,"b":[true,null]}"""), Gen.Const("""{ "a" : 1 }"""), Gen.Const("[1, 2]"), Gen.Const("""{"a":"\u00e9"}"""))
            .Select(t => (byte[]?)System.Text.Encoding.UTF8.GetBytes(t)),
        Gen.Byte.Array[1, 12].Select(b => (byte[]?)[0xFF, .. b]),                      // not UTF-8
        Gen.Int[1_000, 3_000].Select(n => (byte[]?)System.Text.Encoding.UTF8.GetBytes(new string('x', n)))); // long text

    private static readonly Gen<(string Key, byte[]? Value)[]> AnyHeaders = Gen.Select(
        Gen.OneOf(Gen.Const("a"), Gen.Const("b"), Gen.Const("c")),
        Gen.OneOf(
            Gen.Const((byte[]?)null),
            TestSupport.Unicode(0, 8, loneSurrogates: false).Select(t => (byte[]?)System.Text.Encoding.UTF8.GetBytes(t)),
            Gen.Byte.Array[1, 6].Select(b => (byte[]?)[0xC3, .. b, 0xFF]))).Array[0, 4];

    private static bool SameBytes(byte[]? a, byte[]? b) => (a ?? []).AsSpan().SequenceEqual(b ?? []);

    [Fact]
    public void A_message_keeps_its_original_bytes_only_when_its_text_does_not_have_them()
        => Gen.Select(AnyBytes, AnyBytes, AnyHeaders).Array[1, 8].Sample(contents =>
        {
            var records = contents.Select((c, i) => new FakeRecord(0, i, T0, 0)
            {
                Content = new Confluent.Kafka.Message<byte[], byte[]>
                {
                    Key = c.Item1!, Value = c.Item2!,
                    Headers = [.. c.Item3.Select(h => new Confluent.Kafka.Header(h.Key, h.Value))],
                },
            }).ToList();
            var log = new FakeLog("orders", new Dictionary<int, (long, long, IReadOnlyList<FakeRecord>)> { [0] = (0, records.Count, records) });
            var page = Browse(new FakeKafkaClients(log, 1), new BrowseRequest { ClusterId = Guid.Empty, Topic = log.Topic, StartFrom = StartFrom.Oldest }, stallAllowed: false);
            Assert.Equal(contents.Length, page.Messages.Count);

            foreach (var m in page.Messages)
            {
                var (key, value, headers) = contents[m.Offset];
                Assert.Equal((key?.Length ?? 0) + (value?.Length ?? 0), m.SizeBytes);
                foreach (var (payload, raw, original) in new[] { (m.Key, m.RawKey, key), (m.Value, m.RawValue, value) })
                {
                    // The text is the bytes exactly: keeping them too would only cost memory.
                    var textIsExact = payload.Format is PayloadFormat.Json or PayloadFormat.Text && SameBytes(System.Text.Encoding.UTF8.GetBytes(payload.Text), original);
                    Assert.Equal(original is { Length: > 0 } && !textIsExact, raw is not null);
                    Assert.True(SameBytes(raw ?? System.Text.Encoding.UTF8.GetBytes(payload.Text), original), $"{payload.Format} {payload.Text} doesn't give back the bytes");
                    // Missing (a tombstone, for a value) and empty stay apart.
                    Assert.Equal(original is null, payload.Format == PayloadFormat.Null);
                }

                // Headers: kept as sent only when the dictionary can't show them (a repeated key, a missing or non-UTF-8 value).
                var headersAreExact = headers.Select(h => h.Key).Distinct().Count() == headers.Length
                    && headers.All(h => h.Value is not null && System.Text.Unicode.Utf8.IsValid(h.Value));
                Assert.Equal(!headersAreExact, m.RawHeaders is not null);
                if (m.RawHeaders is { } rawHeaders)
                    Assert.True(rawHeaders.Count == headers.Length && rawHeaders.Zip(headers).All(x => x.First.Key == x.Second.Key
                        && (x.First.Value is null ? x.Second.Value is null : SameBytes(x.First.Value, x.Second.Value) && x.Second.Value is not null)),
                        "the headers as sent");
                else
                    Assert.Equal(headers.ToDictionary(h => h.Key, h => System.Text.Encoding.UTF8.GetString(h.Value!)), m.Headers);
            }
        }, iter: 300, threads: 1);
}
