using Gregor.Core;
using Gregor.Core.Storage;
using Microsoft.Extensions.DependencyInjection;

// Reseed so every run starts from the same data (needs `podman compose up -d`).
var repoRoot = AppContext.BaseDirectory;
while (!File.Exists(Path.Combine(repoRoot, "Gregor.slnx"))) repoRoot = Path.GetDirectoryName(repoRoot) ?? throw new InvalidOperationException("Run from inside the repo.");
using (var seed = System.Diagnostics.Process.Start(new System.Diagnostics.ProcessStartInfo("bash", "scripts/seed-test-data.sh") { WorkingDirectory = repoRoot, RedirectStandardOutput = true, RedirectStandardError = true })!)
{
    await seed.WaitForExitAsync();
    Console.WriteLine(seed.ExitCode == 0 ? "Seeded test data." : $"Seeding failed: {await seed.StandardError.ReadToEndAsync()}");
}

var path = Path.Combine(Path.GetTempPath(), "gregor-e2e.json"); File.Delete(path);
var sp = new ServiceCollection().AddSingleton<IClusterConnectionStore>(new JsonFileConnectionStore(Gregor.Core.Storage.SecretProtector.ForCurrentPlatform(), TimeProvider.System, path)).AddGregorCore().BuildServiceProvider();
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

// ================= v2 =================

// --- Protobuf via Schema Registry (produced with Confluent's serializer + generated classes) ---
var protoTopic = $"shipments-proto-{DateTime.UtcNow:HHmmss}";
using (var srClient2 = new Confluent.SchemaRegistry.CachedSchemaRegistryClient(new Confluent.SchemaRegistry.SchemaRegistryConfig { Url = "http://localhost:8081" }))
using (var protoProducer = new Confluent.Kafka.ProducerBuilder<string, Gregor.E2E.Proto.Shipment>(new Confluent.Kafka.ProducerConfig { BootstrapServers = "localhost:9092" })
    .SetValueSerializer(new Confluent.SchemaRegistry.Serdes.ProtobufSerializer<Gregor.E2E.Proto.Shipment>(srClient2)).Build())
{
    for (int i = 1; i <= 3; i++)
    {
        var sh = new Gregor.E2E.Proto.Shipment
        {
            Id = $"sh-{i}", WeightGrams = 9_007_199_254_740_993L * (i == 3 ? 1 : 0) + i * 1500, Express = i == 2, Price = i * 10.5, Delta = -i,
            Status = i == 2 ? Gregor.E2E.Proto.Shipment.Types.Status.Shipped : Gregor.E2E.Proto.Shipment.Types.Status.Packed,
            To = new Gregor.E2E.Proto.Shipment.Types.Address { City = i == 2 ? "Prague" : "Brno", Zip = "11000" },
            ShippedAt = Google.Protobuf.WellKnownTypes.Timestamp.FromDateTimeOffset(new DateTimeOffset(2026, 12, 11, 22, 0, i, TimeSpan.Zero)),
        };
        sh.Tags.Add(["fragile", $"t{i}"]); sh.Qty.Add("A-1", i); sh.Qty.Add("B-2", 10 * i); sh.Boxes.Add([1, 2, i]);
        await protoProducer.ProduceAsync(protoTopic, new Confluent.Kafka.Message<string, Gregor.E2E.Proto.Shipment> { Key = $"sh-{i}", Value = sh });
    }
}
var protoMsgs = await Browse(new BrowseRequest { ClusterId = conn.Id, Topic = protoTopic, StartFrom = StartFrom.Oldest });
var sh2 = protoMsgs.FirstOrDefault(m => m.Key.Display == "sh-2");
Check("Protobuf decoded to JSON", protoMsgs.Count == 3 && protoMsgs.All(m => m.Value.Format == PayloadFormat.Protobuf) && sh2 is not null
    && sh2.Value.Text.Contains("\"status\":\"SHIPPED\"") && sh2.Value.Text.Contains("\"to\":{\"city\":\"Prague\",\"zip\":\"11000\"}")
    && sh2.Value.Text.Contains("\"qty\":{\"A-1\":2,\"B-2\":20}") && sh2.Value.Text.Contains("\"boxes\":[1,2,2]")
    && sh2.Value.Text.Contains("\"shipped_at\":\"2026-12-11T22:00:02.000Z\"") && sh2.Value.Text.Contains("\"delta\":-2") && sh2.Value.Text.Contains("\"express\":true"),
    sh2?.Value.Text);
var sh3 = protoMsgs.First(m => m.Key.Display == "sh-3");
Check("Protobuf int64 beyond 2^53 kept exact (as string)", sh3.Value.Text.Contains("\"weight_grams\":\"9007199254745493\""), sh3.Value.Text[..80]);
var protoFiltered = await Browse(new BrowseRequest { ClusterId = conn.Id, Topic = protoTopic, StartFrom = StartFrom.Oldest, Filter = "value.status === 'SHIPPED' && value.to.city === 'Prague' && value.qty['B-2'] === 20" });
Check("JS filter on Protobuf fields", protoFiltered.Count == 1 && protoFiltered[0].Key.Display == "sh-2", $"got {protoFiltered.Count}");

// --- Editing an Avro value on re-send: JSON → Avro with the same schema ---
var edited = third!.Value.Display.Replace("301.5", "999.25").Replace("\"manual review\"", "null").Replace("\"CZK\"", "\"EUR\"");
var editedResult = await producer.ProduceAsync(new ProduceRequest(conn.Id, avroTopic, "pay-3-edited", edited) { ValueSchemaId = third.Value.SchemaId });
var editedBack = (await Browse(new BrowseRequest { ClusterId = conn.Id, Topic = avroTopic, StartFrom = StartFrom.Offset, Partition = editedResult.Partition, Offset = editedResult.Offset }))[0];
Check("edited Avro re-encodes with the same schema", editedBack.Value.Format == PayloadFormat.Avro && editedBack.Value.SchemaId == third.Value.SchemaId
    && editedBack.Value.Text == """{"id":"pay-3","amount":999.25,"currency":"EUR","tags":["card","batch-3"],"note":null}""", editedBack.Value.Text);
string? avroError = null;
try { await producer.ProduceAsync(new ProduceRequest(conn.Id, avroTopic, "bad", edited.Replace("\"EUR\"", "\"USD\"")) { ValueSchemaId = third.Value.SchemaId }); }
catch (FormatException ex) { avroError = ex.Message; }
Check("invalid Avro edit is rejected with a clear message", avroError == "value.currency must be one of: CZK, EUR.", avroError);
string? missingError = null;
try { await producer.ProduceAsync(new ProduceRequest(conn.Id, avroTopic, "bad", """{"id":"x","amount":1,"currency":"CZK"}""") { ValueSchemaId = third.Value.SchemaId }); }
catch (FormatException ex) { missingError = ex.Message; }
Check("missing required Avro field is rejected", missingError == "value.tags is required by the schema.", missingError);
var jsEdited = await producer.ProduceAsync(new ProduceRequest(conn.Id, avroTopic, "js-2", """{"id":"js-2","ok":false}""") { ValueSchemaId = js!.Value.SchemaId });
var jsBack = (await Browse(new BrowseRequest { ClusterId = conn.Id, Topic = avroTopic, StartFrom = StartFrom.Offset, Partition = jsEdited.Partition, Offset = jsEdited.Offset }))[0];
Check("edited JSON Schema value keeps its schema", jsBack.Value.Format == PayloadFormat.JsonSchema && jsBack.Value.SchemaId == js.Value.SchemaId && jsBack.Value.Text == """{"id":"js-2","ok":false}""");

// --- Reset offsets ---
var beforeReset = await clusters.GetConsumerGroupDetailsAsync(conn.Id, "billing-service");
var resetReq = new ResetOffsetsRequest { ClusterId = conn.Id, GroupId = "billing-service", Topic = "orders", Strategy = ResetStrategy.Earliest };
var preview = await clusters.PreviewResetAsync(resetReq);
Check("reset preview: earliest, nothing changed yet", preview.CanApply && preview.Rows.All(r => r.New == r.Low) && preview.Reprocessed == 120 - 0 + 0 && (await clusters.GetConsumerGroupDetailsAsync(conn.Id, "billing-service")).TotalLag == beforeReset.TotalLag,
    $"reprocess {preview.Reprocessed}, skip {preview.Skipped}");
var applied = await clusters.ApplyResetAsync(resetReq, preview);
var afterReset = await clusters.GetConsumerGroupDetailsAsync(conn.Id, "billing-service");
Check("reset applied: whole topic is lag", afterReset.TotalLag == afterReset.Partitions.Sum(p => p.HighOffset - p.LowOffset), $"lag {afterReset.TotalLag}");
var undoReq = resetReq with { Strategy = ResetStrategy.Explicit, Offsets = applied.PreviousOffsets };
await clusters.ApplyResetAsync(undoReq, await clusters.PreviewResetAsync(undoReq));
var afterUndo = await clusters.GetConsumerGroupDetailsAsync(conn.Id, "billing-service");
Check("undo restores the previous offsets", afterUndo.Partitions.Select(p => (p.Partition, p.CommittedOffset)).SequenceEqual(beforeReset.Partitions.Select(p => (p.Partition, p.CommittedOffset))),
    string.Join(" ", afterUndo.Partitions.Select(p => $"p{p.Partition}:{p.CommittedOffset}")));
var shift = await clusters.PreviewResetAsync(resetReq with { Strategy = ResetStrategy.ShiftBy, Shift = -10, Partitions = [1] });
Check("shift-by preview on one partition", shift.Rows.Count == 1 && shift.Rows[0].New == 8 && shift.Reprocessed == 10, $"p1 → {shift.Rows.FirstOrDefault()?.New}");
var stale = await clusters.PreviewResetAsync(resetReq with { Strategy = ResetStrategy.Latest });
await clusters.ApplyResetAsync(resetReq with { Strategy = ResetStrategy.ToOffset, Offset = 5, Partitions = [0] }, await clusters.PreviewResetAsync(resetReq with { Strategy = ResetStrategy.ToOffset, Offset = 5, Partitions = [0] }));
string? staleError = null;
try { await clusters.ApplyResetAsync(resetReq with { Strategy = ResetStrategy.Latest }, stale); } catch (InvalidOperationException ex) { staleError = ex.Message; }
Check("stale preview is refused", staleError?.Contains("changed since the preview") == true, staleError);
await clusters.ApplyResetAsync(undoReq, await clusters.PreviewResetAsync(undoReq)); // back to the seeded state
var audit = File.ReadAllLines(Gregor.Core.Storage.GregorPaths.ResetAuditLog);
Check("audit log records each reset with previous offsets", audit.Length >= 4 && audit[^1].Contains("\"group\":\"billing-service\"") && audit[^1].Contains("\"from\""), $"{audit.Length} entries");

// Active group: Kafka refuses, Gregor explains before trying
using (var active = new Confluent.Kafka.ConsumerBuilder<byte[], byte[]>(new Confluent.Kafka.ConsumerConfig { BootstrapServers = "localhost:9092", GroupId = "active-group", AutoOffsetReset = Confluent.Kafka.AutoOffsetReset.Earliest }).Build())
{
    active.Subscribe("orders");
    var until = DateTime.UtcNow.AddSeconds(20);
    while (active.Assignment.Count == 0 && DateTime.UtcNow < until) active.Consume(TimeSpan.FromMilliseconds(200));
    var activeReq = new ResetOffsetsRequest { ClusterId = conn.Id, GroupId = "active-group", Topic = "orders", Strategy = ResetStrategy.Earliest };
    var activePreview = await clusters.PreviewResetAsync(activeReq);
    string? activeError = null;
    try { await clusters.ApplyResetAsync(activeReq, activePreview with { Blocker = null }); } catch (InvalidOperationException ex) { activeError = ex.Message; }
    Check("active group: blocked with explanation", !activePreview.CanApply && activePreview.Blocker!.Contains("active member") && activeError is not null, activePreview.Blocker);
    active.Close();
}

// A group that doesn't exist yet can be previewed (the broker answers state Dead): the reset will create its commits.
// Only failures of the group check itself stop a preview.
var newGroupPreview = await clusters.PreviewResetAsync(new ResetOffsetsRequest
{
    ClusterId = conn.Id, GroupId = $"never-used-{Guid.NewGuid():N}", Topic = "orders", Strategy = ResetStrategy.Earliest,
});
Check("reset preview for a group that doesn't exist yet", newGroupPreview.Blocker is null && newGroupPreview.MemberCount == 0 && newGroupPreview.Rows.All(r => r.Current < 0),
    $"state {newGroupPreview.GroupState}, {newGroupPreview.Rows.Count} partitions");

// --- OS keychain (Linux Secret Service), only when a keyring is running ---
if (Environment.GetEnvironmentVariable("GREGOR_TEST_KEYRING") == "1")
{
    var kcPath = Path.Combine(Path.GetTempPath(), $"gregor-kc-{Guid.NewGuid():N}.json");
    var kcStore = new JsonFileConnectionStore(Gregor.Core.Storage.SecretProtector.ForCurrentPlatform(), TimeProvider.System, kcPath);
    var secretConn = new ClusterConnection { Name = "secure", BootstrapServers = "x:9092", SecurityProtocol = SecurityProtocolKind.SaslSsl, SaslMechanism = SaslMechanismKind.ScramSha512, SaslUsername = "u", SaslPassword = "s3cr3t-🔑" };
    await kcStore.SaveAsync(secretConn);
    var fileText = File.ReadAllText(kcPath);
    var readBack = await new JsonFileConnectionStore(Gregor.Core.Storage.SecretProtector.ForCurrentPlatform(), TimeProvider.System, kcPath).GetAsync(secretConn.Id);
    Check("keychain: password not in file, read back intact", !fileText.Contains("s3cr3t") && fileText.Contains("secret-service:") && readBack?.SaslPassword == "s3cr3t-🔑", fileText.Split('\n').FirstOrDefault(l => l.Contains("SaslPassword"))?.Trim());
    await kcStore.DeleteAsync(secretConn.Id);
    Check("keychain: deleting the connection removes the secret", !SecretServiceHas($"{secretConn.Id}/sasl"));
}

try { await clusters.GetTopicsAsync(Guid.NewGuid()); Check("unknown cluster throws", false); } catch (KeyNotFoundException) { Check("unknown cluster → KeyNotFound", true); }

Console.WriteLine($"\n{pass} passed, {fail} failed");

// Whether the Linux Secret Service holds a Gregor secret for this key.
static bool SecretServiceHas(string key)
{
    var psi = new System.Diagnostics.ProcessStartInfo("secret-tool", ["lookup", "service", "gregor", "account", key]) { RedirectStandardOutput = true };
    using var p = System.Diagnostics.Process.Start(psi)!;
    var output = p.StandardOutput.ReadToEnd();
    p.WaitForExit();
    return p.ExitCode == 0 && output.Length > 0;
}
