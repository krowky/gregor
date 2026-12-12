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
            + $"partition {Request.Partition?.ToString() ?? "all"}, offset {Request.Offset}, time {Request.Timestamp:HH:mm:ss}\n  seed {Seed}";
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
        from seed in Gen.Int
        select new Scenario(log, new BrowseRequest
        {
            ClusterId = Guid.Empty, Topic = log.Topic, StartFrom = startFrom, Limit = limit, Filter = filter, MaxScanned = maxScanned,
            Partition = partition, Offset = offset, Timestamp = timestamp,
        }, seed);

    // --- Running a browse ---

    private sealed record Page(List<KafkaMessage> Messages, BrowseStats Stats);

    private static Page Browse(Scenario s, BrowseRequest request)
    {
        // "Now" for a time search without a time: a minute after the last message.
        var clock = new FakeTimeProvider(new DateTimeOffset(T0.AddMinutes(10)));
        var browser = new MessageBrowser(new FakeKafkaClients(s.Log, s.Seed), new PayloadDecoderFactory(new SchemaRegistryClients()), new JsMessageFilterFactory(clock), clock);
        BrowseStats? stats = null;
        var messages = Task.Run(async () =>
        {
            var list = new List<KafkaMessage>();
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            await foreach (var m in browser.BrowseAsync(request with { OnCompleted = x => stats = x }, timeout.Token)) list.Add(m);
            return list;
        }).GetAwaiter().GetResult();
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

    private static IEnumerable<int> SelectedPartitions(Scenario s)
        => s.Request.Partition is int p ? [p] : s.Log.Partitions.Keys.Order();

    /// <summary>Where a forward browse (Oldest, Offset, Timestamp) starts in a partition.</summary>
    private static long ForwardStart(Scenario s, int partition)
    {
        var (low, high, records) = s.Log.Partitions[partition];
        var r = s.Request;
        return r.StartFrom switch
        {
            StartFrom.Oldest => low,
            StartFrom.Offset => Math.Clamp(r.Offset ?? low, low, high),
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
}
