using Gregor.Core;
using Gregor.Core.Storage;
using Microsoft.Extensions.DependencyInjection;

var path = Path.Combine(Path.GetTempPath(), "gregor-e2e.json"); File.Delete(path);
var sp = new ServiceCollection().AddSingleton<IClusterConnectionStore>(new JsonFileConnectionStore(path)).AddGregorCore().BuildServiceProvider();
var store = sp.GetRequiredService<IClusterConnectionStore>();
var clusters = sp.GetRequiredService<IClusterService>();
var browser = sp.GetRequiredService<IMessageBrowser>();
var producer = sp.GetRequiredService<IMessageProducer>();
var conn = new ClusterConnection { Name = "local", BootstrapServers = "localhost:9092" };
await store.SaveAsync(conn);
int pass = 0, fail = 0;
void Check(string name, bool ok, string info = "") { if (ok) pass++; else fail++; Console.WriteLine($"{(ok ? "PASS" : "FAIL")}  {name} {info}"); }
async Task<List<KafkaMessage>> Browse(BrowseRequest r, CancellationToken ct = default) { var l = new List<KafkaMessage>(); await foreach (var m in browser.BrowseAsync(r, ct)) l.Add(m); return l; }
BrowseRequest Req(StartFrom s, int limit = 500, string? filter = null) => new() { ClusterId = conn.Id, Topic = "orders", StartFrom = s, Limit = limit, Filter = filter };

var topics = await clusters.GetTopicsAsync(conn.Id);
var orders = topics.Single(t => t.Name == "orders");
Check("topics listed, internal hidden", topics.Any(t => t.Name == "empty-topic") && !topics.Any(t => t.Name.StartsWith("__")), string.Join(",", topics.Select(t => t.Name)));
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

try { await clusters.GetTopicsAsync(Guid.NewGuid()); Check("unknown cluster throws", false); } catch (KeyNotFoundException) { Check("unknown cluster → KeyNotFound", true); }

Console.WriteLine($"\n{pass} passed, {fail} failed");
