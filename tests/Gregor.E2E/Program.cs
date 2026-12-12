using Gregor.Core;
using Gregor.Core.Storage;
using Microsoft.Extensions.DependencyInjection;

// Reseed so every run starts from the same data (needs `docker compose up -d`).
var repoRoot = AppContext.BaseDirectory;
while (!File.Exists(Path.Combine(repoRoot, "Gregor.slnx"))) repoRoot = Path.GetDirectoryName(repoRoot) ?? throw new InvalidOperationException("Run from inside the repo.");
using (var seed = System.Diagnostics.Process.Start(new System.Diagnostics.ProcessStartInfo("bash", "scripts/seed-test-data.sh") { WorkingDirectory = repoRoot, RedirectStandardOutput = true, RedirectStandardError = true })!)
{
    await seed.WaitForExitAsync();
    Console.WriteLine(seed.ExitCode == 0 ? "Seeded test data." : $"Seeding failed: {await seed.StandardError.ReadToEndAsync()}");
}

var path = Path.Combine(Path.GetTempPath(), "gregor-e2e.json"); File.Delete(path);
var sp = new ServiceCollection().AddSingleton<IClusterConnectionStore>(new JsonFileConnectionStore(path)).AddGregorCore().BuildServiceProvider();
var store = sp.GetRequiredService<IClusterConnectionStore>();
var clusters = sp.GetRequiredService<IClusterService>();
var browser = sp.GetRequiredService<IMessageBrowser>();
var producer = sp.GetRequiredService<IMessageProducer>();
var conn = new ClusterConnection { Name = "local", BootstrapServers = "localhost:9092", SchemaRegistryUrl = "http://localhost:8081" };
await store.SaveAsync(conn);
int pass = 0, fail = 0;
void Check(string name, bool ok, string? info = "") { if (ok) pass++; else fail++; Console.WriteLine($"{(ok ? "PASS" : "FAIL")}  {name} {info}"); }
async Task<List<KafkaMessage>> Browse(BrowseRequest r, CancellationToken ct = default) { var l = new List<KafkaMessage>(); await foreach (var m in browser.BrowseAsync(r, ct)) l.Add(m); return l; }
BrowseRequest Req(StartFrom s, int limit = 500, string? filter = null) => new() { ClusterId = conn.Id, Topic = "orders", StartFrom = s, Limit = limit, Filter = filter };

var topics = await clusters.GetTopicsAsync(conn.Id);
var orders = topics.Single(t => t.Name == "orders");
Check("topics listed, internal hidden", topics.Any(t => t.Name == "empty-topic") && !topics.Any(t => t.Name.StartsWith("_")), string.Join(",", topics.Select(t => t.Name)));
Check("orders: 3 partitions, 300 msgs", orders.PartitionCount == 3 && orders.MessageCount == 300, $"{orders.PartitionCount}p/{orders.MessageCount}");

var parts = await clusters.GetPartitionsAsync(conn.Id, "orders");
Check("partition counts sum to 300", parts.Sum(p => p.MessageCount) == 300, string.Join(" ", parts.Select(p => $"p{p.Partition}:{p.LowOffset}-{p.HighOffset}")));

var all = await Browse(Req(StartFrom.Oldest));
Check("oldest: all 300 read, unique", all.Count == 300 && all.Select(m => (m.Partition, m.Offset)).Distinct().Count() == 300);
var m0 = all.First(m => m.Key.Display == "order-10");
Check("decoded key/json/headers", m0.Value.Format == PayloadFormat.Json && m0.Value.Display.Contains("FAILED") && m0.Headers.GetValueOrDefault("source") == "shop", $"{m0.Key.Display} {m0.Headers.GetValueOrDefault("source")}");

var newest = await Browse(Req(StartFrom.Newest, 30));
var maxPerPart = all.GroupBy(m => m.Partition).ToDictionary(g => g.Key, g => g.Max(m => m.Offset));
Check("newest 30: 10 per partition, includes last", newest.Count == 30 && maxPerPart.All(kv => newest.Any(m => m.Partition == kv.Key && m.Offset == kv.Value)), $"count={newest.Count}");

var limited = await Browse(Req(StartFrom.Oldest, 25));
Check("limit respected", limited.Count == 25);

var failed = await Browse(Req(StartFrom.Oldest, 500, "value.status === 'FAILED'"));
Check("filter FAILED → 30", failed.Count == 30 && failed.All(m => m.Value.Display.Contains("FAILED")), $"got {failed.Count}");
var hdr = await Browse(Req(StartFrom.Oldest, 500, "headers.source === 'billing' && value.amount > 600"));
Check("filter header+amount", hdr.Count == all.Count(m => m.Headers["source"] == "billing" && int.Parse(System.Text.Json.JsonDocument.Parse(m.Value.Display).RootElement.GetProperty("amount").ToString()) > 600), $"got {hdr.Count}");

var off = await Browse(new BrowseRequest { ClusterId = conn.Id, Topic = "orders", StartFrom = StartFrom.Offset, Offset = 50, Partition = 1, Limit = 1000 });
Check("offset 50 on partition 1", off.Count > 0 && off.All(m => m.Partition == 1) && off.Min(m => m.Offset) == 50, $"{off.Count} msgs from {off.FirstOrDefault()?.Offset}");

var mid = all.OrderBy(m => m.Timestamp).ElementAt(150).Timestamp;
var byTs = await Browse(new BrowseRequest { ClusterId = conn.Id, Topic = "orders", StartFrom = StartFrom.Timestamp, Timestamp = mid, Limit = 1000 });
Check("timestamp seek", byTs.Count > 0 && byTs.Count < 300 && byTs.All(m => m.Timestamp >= mid), $"{byTs.Count} msgs ≥ {mid:HH:mm:ss.fff}");
var future = await Browse(new BrowseRequest { ClusterId = conn.Id, Topic = "orders", StartFrom = StartFrom.Timestamp, Timestamp = DateTimeOffset.UtcNow.AddDays(1) });
Check("future timestamp → empty", future.Count == 0);

var empty = await Browse(new BrowseRequest { ClusterId = conn.Id, Topic = "empty-topic", StartFrom = StartFrom.Oldest });
Check("empty topic completes", empty.Count == 0);

// cancellation mid-stream
using var cts = new CancellationTokenSource(); int seen = 0;
var sw = System.Diagnostics.Stopwatch.StartNew();
try { await foreach (var _ in browser.BrowseAsync(Req(StartFrom.Oldest), cts.Token)) if (++seen == 5) cts.Cancel(); } catch (OperationCanceledException) { }
Check("cancellation stops stream", seen == 5 && sw.ElapsedMilliseconds < 5000, $"{seen} msgs, {sw.ElapsedMilliseconds} ms");
// early break
int br = 0; await foreach (var _ in browser.BrowseAsync(Req(StartFrom.Oldest))) if (++br == 3) break;
Check("early break ok", br == 3);

try { await Browse(Req(StartFrom.Oldest, 10, "value.status ===")); Check("bad filter throws", false); }
catch (Gregor.Core.Filtering.FilterSyntaxException) { Check("bad filter throws FilterSyntaxException", true); }

var pr = await producer.ProduceAsync(new ProduceRequest(conn.Id, "orders", "order-999", "{\"id\":999,\"status\":\"RETRY\"}", new Dictionary<string, string> { ["source"] = "gregor" }, 2));
var back = await Browse(new BrowseRequest { ClusterId = conn.Id, Topic = "orders", StartFrom = StartFrom.Offset, Partition = 2, Offset = pr.Offset });
Check("produce + read back", back.Count == 1 && back[0].Key.Display == "order-999" && back[0].Headers["source"] == "gregor", $"p{pr.Partition}@{pr.Offset}");

var groups = await clusters.GetConsumerGroupsAsync(conn.Id);
Check("consumer groups: billing-service, no browser groups", groups.Any(g => g.GroupId == "billing-service") && !groups.Any(g => g.GroupId.StartsWith("gregor-")), string.Join(",", groups.Select(g => $"{g.GroupId}({g.State})")));
var lag = await clusters.GetConsumerGroupLagAsync(conn.Id, "billing-service");
Check("lag: total = 301 - 120 = 181", lag.Sum(l => l.Lag) == 181, string.Join(" ", lag.Select(l => $"p{l.Partition}:{l.CommittedOffset}/{l.HighOffset}→{l.Lag}")));


// ---------- v1 features ----------
var details = await clusters.GetConsumerGroupDetailsAsync(conn.Id, "billing-service");
Check("group details: state, members, total lag", details.TotalLag == 181 && details.MemberCount == 0 && details.Topics.SequenceEqual(["orders"]), $"{details.State}, {details.MemberCount} members, lag {details.TotalLag}");

// Browse unconsumed: start at each partition's next offset → exactly the lag
var starts = details.Partitions.Where(p => p.Topic == "orders").ToDictionary(p => p.Partition, p => p.NextOffset);
var unconsumed = await Browse(new BrowseRequest { ClusterId = conn.Id, Topic = "orders", StartFrom = StartFrom.Offset, StartOffsets = starts, Limit = 10_000 });
Check("browse unconsumed = lag (181)", unconsumed.Count == 181 && unconsumed.All(m => m.Offset >= starts[m.Partition]), $"got {unconsumed.Count}");

// Load older: newest 30, then the 30 before them, no overlap, contiguous per partition
var page1 = await Browse(Req(StartFrom.Newest, 30));
var oldest1 = page1.GroupBy(m => m.Partition).ToDictionary(g => g.Key, g => g.Min(m => m.Offset));
var page2 = await Browse(new BrowseRequest { ClusterId = conn.Id, Topic = "orders", StartFrom = StartFrom.Newest, Limit = 30, EndBefore = oldest1 });
var overlap = page1.Select(m => (m.Partition, m.Offset)).Intersect(page2.Select(m => (m.Partition, m.Offset))).Count();
var contiguous = page2.GroupBy(m => m.Partition).All(g => g.Max(m => m.Offset) == oldest1[g.Key] - 1);
Check("load older: next page, no overlap, contiguous", page2.Count == 30 && overlap == 0 && contiguous, $"{page2.Count} msgs, overlap {overlap}");
var nothingOlder = await Browse(new BrowseRequest { ClusterId = conn.Id, Topic = "orders", StartFrom = StartFrom.Newest, Limit = 30, EndBefore = new Dictionary<int, long> { [0] = 0, [1] = 0, [2] = 0 } });
Check("load older at start of log → empty", nothingOlder.Count == 0);

// Newest + filter scans backwards until it has enough matches (regression: used to read only the newest N)
var newestFailed = await Browse(new BrowseRequest { ClusterId = conn.Id, Topic = "orders", StartFrom = StartFrom.Newest, Limit = 10, Filter = "value.status === 'FAILED'" });
// "Newest" per partition: every returned match is newer than every FAILED message of its partition that wasn't returned.
var allFailed = all.Where(m => m.Value.Text.Contains("FAILED")).ToList();
var returned = newestFailed.Select(m => (m.Partition, m.Offset)).ToHashSet();
var prefixOk = allFailed.Where(m => !returned.Contains((m.Partition, m.Offset)))
    .All(miss => newestFailed.Where(r => r.Partition == miss.Partition).All(r => r.Offset > miss.Offset));
Check("newest + filter returns the newest matches", newestFailed.Count == 10 && prefixOk, $"got {newestFailed.Count}, per-partition newest: {prefixOk}");
// …and Load older continues with exactly the remaining matches, no duplicates or gaps
var pagedSeen = newestFailed.Select(m => (m.Partition, m.Offset)).ToHashSet();
BrowseStats? st = null;
await Browse(new BrowseRequest { ClusterId = conn.Id, Topic = "orders", StartFrom = StartFrom.Newest, Limit = 10, Filter = "value.status === 'FAILED'", OnCompleted = x => st = x });
for (int page = 0; page < 10 && st is { HasOlder: true }; page++)
{
    var bounds = st.OlderPageBounds([0, 1, 2]); st = null;
    foreach (var m in await Browse(new BrowseRequest { ClusterId = conn.Id, Topic = "orders", StartFrom = StartFrom.Newest, Limit = 10, Filter = "value.status === 'FAILED'", EndBefore = bounds, OnCompleted = x => st = x }))
        if (!pagedSeen.Add((m.Partition, m.Offset))) { pagedSeen.Clear(); break; }
}
Check("paging newest+filter covers every match once", pagedSeen.Count == allFailed.Count, $"{pagedSeen.Count} of {allFailed.Count}");

// Filter validation for the UI
var ff = sp.GetRequiredService<IMessageFilterFactory>();
Check("filter validate ok/error", ff.Validate("value.status === 'X'") is null && ff.Validate("value.status ===") == "The expression looks incomplete" && ff.Validate("value..x") is { } e2 && !e2.Contains("anonymous"), $"{ff.Validate("value.status ===")} | {ff.Validate("value..x")}");

// Schema Registry: Avro
var avroTopic = $"payments-avro-{DateTime.UtcNow:HHmmss}";
await sp.GetRequiredService<IMessageProducer>().ProduceAsync(new ProduceRequest(conn.Id, avroTopic, "warmup", null)); // auto-creates topic
using (var srClient = new Confluent.SchemaRegistry.CachedSchemaRegistryClient(new Confluent.SchemaRegistry.SchemaRegistryConfig { Url = "http://localhost:8081" }))
{
    var avroSchema = (Avro.RecordSchema)Avro.Schema.Parse("""
        {"type":"record","name":"Payment","namespace":"demo","fields":[
          {"name":"id","type":"string"},
          {"name":"amount","type":"double"},
          {"name":"currency","type":{"type":"enum","name":"Currency","symbols":["CZK","EUR"]}},
          {"name":"tags","type":{"type":"array","items":"string"}},
          {"name":"note","type":["null","string"],"default":null}]}
        """);
    var ser = new Confluent.SchemaRegistry.Serdes.AvroSerializer<Avro.Generic.GenericRecord>(srClient);
    using var avroProducer = new Confluent.Kafka.ProducerBuilder<string, Avro.Generic.GenericRecord>(new Confluent.Kafka.ProducerConfig { BootstrapServers = "localhost:9092" })
        .SetValueSerializer(ser).Build();
    for (int i = 1; i <= 5; i++)
    {
        var rec = new Avro.Generic.GenericRecord(avroSchema);
        rec.Add("id", $"pay-{i}"); rec.Add("amount", i * 100.5);
        rec.Add("currency", new Avro.Generic.GenericEnum((Avro.EnumSchema)avroSchema["currency"].Schema, i % 2 == 0 ? "EUR" : "CZK"));
        rec.Add("tags", new object[] { "card", $"batch-{i}" }); rec.Add("note", i == 3 ? "manual review" : null);
        await avroProducer.ProduceAsync(avroTopic, new Confluent.Kafka.Message<string, Avro.Generic.GenericRecord> { Key = $"pay-{i}", Value = rec });
    }

    // JSON Schema: register + hand-made wire format (magic 0 + schema id + JSON)
    var jsonId = await srClient.RegisterSchemaAsync($"{avroTopic}-json-value", new Confluent.SchemaRegistry.Schema("""{"type":"object","properties":{"id":{"type":"string"}}}""", Confluent.SchemaRegistry.SchemaType.Json));
    var jsonBytes = new byte[] { 0 }.Concat(BitConverter.GetBytes(System.Net.IPAddress.HostToNetworkOrder(jsonId))).Concat(System.Text.Encoding.UTF8.GetBytes("""{"id":"js-1","ok":true}""")).ToArray();
    await sp.GetRequiredService<IMessageProducer>().ProduceAsync(new ProduceRequest(conn.Id, avroTopic, "js-1", null) { RawValue = jsonBytes });
}

var avroMsgs = await Browse(new BrowseRequest { ClusterId = conn.Id, Topic = avroTopic, StartFrom = StartFrom.Oldest, Limit = 100 });
var avros = avroMsgs.Where(m => m.Value.Format == PayloadFormat.Avro).ToList();
var third = avros.FirstOrDefault(m => m.Key.Display == "pay-3");
Check("Avro decoded to JSON", avros.Count == 5 && third is not null && third.Value.Display.Contains("\"currency\": \"CZK\"") && third.Value.Display.Contains("manual review") && third.Value.Compact!.Contains("\"tags\":[\"card\",\"batch-3\"]"), third?.Value.Compact);
var js = avroMsgs.FirstOrDefault(m => m.Key.Display == "js-1");
Check("JSON Schema decoded", js?.Value.Format == PayloadFormat.JsonSchema && js.Value.SchemaId > 0 && js.Value.Compact == """{"id":"js-1","ok":true}""", js?.Value.Format.ToString());
var avroFilter = await Browse(new BrowseRequest { ClusterId = conn.Id, Topic = avroTopic, StartFrom = StartFrom.Oldest, Filter = "value.currency === 'EUR' && value.amount > 300" });
Check("JS filter on Avro fields", avroFilter.Count == 1 && avroFilter[0].Key.Display == "pay-4", $"got {avroFilter.Count}");

// Exact re-send of an Avro message (raw bytes) decodes identically
var resend = await producer.ProduceAsync(new ProduceRequest(conn.Id, avroTopic, third!.Key.Display, null) { RawValue = third.RawValue });
var back2 = await Browse(new BrowseRequest { ClusterId = conn.Id, Topic = avroTopic, StartFrom = StartFrom.Offset, Partition = resend.Partition, Offset = resend.Offset });
Check("re-send Avro bytes exactly", back2.Count == 1 && back2[0].Value.Display == third.Value.Display && back2[0].RawValue!.SequenceEqual(third.RawValue!));

// Without Schema Registry configured, falls back gracefully
var noSr = conn with { Id = Guid.NewGuid(), SchemaRegistryUrl = null };
await store.SaveAsync(noSr);
var raw = await Browse(new BrowseRequest { ClusterId = noSr.Id, Topic = avroTopic, StartFrom = StartFrom.Oldest, Limit = 3 });
Check("no SR → schema id + hex", raw.Any(m => m.Value.Format == PayloadFormat.SchemaRegistry && m.Value.Display.Contains("no Schema Registry")));

// Connection test
Check("test connection", await clusters.TestConnectionAsync(conn) == 1);

try { await clusters.GetTopicsAsync(Guid.NewGuid()); Check("unknown cluster throws", false); } catch (KeyNotFoundException) { Check("unknown cluster → KeyNotFound", true); }

Console.WriteLine($"\n{pass} passed, {fail} failed");
